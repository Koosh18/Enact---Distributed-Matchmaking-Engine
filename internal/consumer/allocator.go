// Package consumer holds Kafka consumers of the match-lifecycle log (DESIGN.md §9, §10).
//
// This is where the event log EARNS its place: multiple INDEPENDENT consumers read the same
// topic, each with its own offset. The matcher (producer) doesn't know or care who consumes.
// Adding a consumer needs zero matcher changes; a slow/down consumer doesn't block others or
// the producer. That decoupling is the "why Kafka not direct calls" answer (§9.1).
package consumer

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// Allocator consumes match.launched and "provisions a game server" for each match. It's a
// STUB (real provisioning would call a cloud API) — the point is the CONSUMER semantics:
//   - its own consumer group => independent offset from other consumers;
//   - IDEMPOTENT: dedup on lobby_id, so Kafka's at-least-once redelivery (after a crash/rebalance)
//     provisions each match exactly once in EFFECT (§10.3). Redelivered? no-op.
type Allocator struct {
	brokers []string
	topic   string
	group   string

	mu          sync.Mutex
	provisioned map[string]string // lobby_id -> fake server id (the dedup/idempotency store)
}

func NewAllocator(brokers []string, topic string) *Allocator {
	return &Allocator{
		brokers: brokers, topic: topic, group: "game-server-allocator",
		provisioned: map[string]string{},
	}
}

type matchLaunched struct {
	LobbyID string `json:"lobby_id"`
	MatchID string `json:"match_id"`
	Region  string `json:"region"`
	Players int    `json:"players"`
	Bots    int    `json:"bots"`
}

func (a *Allocator) Run(ctx context.Context) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: a.brokers,
		Topic:   a.topic,
		GroupID: a.group, // consumer group => Kafka assigns partitions, tracks our offset
		// Start from the beginning the first time this group runs, so we don't miss history.
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()
	log.Printf("allocator: consuming %s as group %s", a.topic, a.group)
	for {
		msg, err := r.ReadMessage(ctx) // commits offset after successful return
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("allocator: read: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		a.handle(msg)
	}
}

func (a *Allocator) handle(msg kafka.Message) {
	var ev matchLaunched
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		log.Printf("allocator: bad payload: %v", err) // malformed => would go to DLQ (task #5)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, done := a.provisioned[ev.LobbyID]; done {
		// Idempotency: already provisioned this lobby (a redelivery). No-op.
		return
	}
	// "Provision a server" — stub. In prod: call a cloud API with idempotency_key=lobby_id.
	serverID := "gs-" + ev.LobbyID[:8]
	a.provisioned[ev.LobbyID] = serverID
	log.Printf("allocator: provisioned %s for match lobby=%s players=%d bots=%d region=%s",
		serverID, ev.LobbyID[:8], ev.Players, ev.Bots, ev.Region)
}

// Stats returns how many distinct matches this consumer has provisioned (for the dashboard).
func (a *Allocator) Stats() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.provisioned)
}
