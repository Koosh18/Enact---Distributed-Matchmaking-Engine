// Package relay is the OUTBOX RELAY (DESIGN.md §9): it moves committed outbox rows to Kafka.
//
// This is the "delivery" half of the transactional-outbox pattern. The matcher already wrote
// the state change + the outbox event in ONE Postgres transaction (no dual write). The relay's
// only job: read unpublished outbox rows in id order, produce each to the match-lifecycle
// topic keyed by aggregate_id (lobby_id, so per-lobby order is preserved into the partition,
// §10.1), then mark them published.
//
// Guarantees: AT-LEAST-ONCE. If the relay crashes after producing but before marking
// published, it re-produces on restart → a duplicate. That's fine: consumers are idempotent
// (dedup on lobby_id/event), so at-least-once delivery + idempotent consumers = exactly-once
// EFFECT (§10.3). We never lose an event, because it's durable in the outbox until published.
//
// (In production this relay would be replaced by Debezium CDC on the outbox table — the WAL
// becomes the event stream, no relay process. Same guarantees; one fewer moving part. Using a
// relay here keeps the local demo dependency-light.)
package relay

import (
	"context"
	"log"
	"time"

	"github.com/enact/matchmaker/internal/store"
	"github.com/segmentio/kafka-go"
)

const Topic = "match-lifecycle"

type Relay struct {
	st     *store.Store
	writer *kafka.Writer
}

func New(st *store.Store, brokers []string) *Relay {
	return &Relay{
		st: st,
		writer: &kafka.Writer{
			Addr: kafka.TCP(brokers...),
			// Do NOT set Topic here — we set it per-message so this writer could serve multiple
			// topics later. Balancer irrelevant because we always set an explicit partition key.
			Balancer:     &kafka.Hash{}, // partition = hash(key) % partitions → key=lobby_id keeps a lobby on one partition
			RequiredAcks: kafka.RequireOne,
			BatchTimeout: 20 * time.Millisecond,
		},
	}
}

// Run polls the outbox and publishes unpublished rows until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = r.writer.Close()
			return
		case <-t.C:
			if err := r.drain(ctx); err != nil {
				log.Printf("relay: %v", err)
			}
		}
	}
}

// drain publishes a batch of unpublished outbox rows. Processes in id order so per-lobby
// events keep their causal order (filling_started -> ... -> launched).
func (r *Relay) drain(ctx context.Context) error {
	rows, err := r.st.PG.Query(ctx,
		`SELECT id, aggregate_id, event_type, payload::text
		 FROM outbox WHERE published=false ORDER BY id LIMIT 500`)
	if err != nil {
		return err
	}
	type rec struct {
		id      int64
		key     string
		evType  string
		payload string
	}
	var batch []rec
	for rows.Next() {
		var x rec
		if err := rows.Scan(&x.id, &x.key, &x.evType, &x.payload); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, x)
	}
	rows.Close()
	if len(batch) == 0 {
		return nil
	}

	msgs := make([]kafka.Message, len(batch))
	ids := make([]int64, len(batch))
	for i, x := range batch {
		msgs[i] = kafka.Message{
			Topic: Topic,
			Key:   []byte(x.key), // lobby_id → same partition → per-lobby ordering
			Value: []byte(x.payload),
			Headers: []kafka.Header{
				{Key: "event_type", Value: []byte(x.evType)},
			},
		}
		ids[i] = x.id
	}
	// Produce first; only mark published AFTER a successful write. If we crash between,
	// we re-produce on restart (at-least-once) — never lose the event.
	if err := r.writer.WriteMessages(ctx, msgs...); err != nil {
		return err
	}
	_, err = r.st.PG.Exec(ctx, `UPDATE outbox SET published=true WHERE id = ANY($1)`, ids)
	return err
}
