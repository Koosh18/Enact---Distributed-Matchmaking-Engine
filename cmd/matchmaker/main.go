// Command matchmaker runs the Enact matchmaking service.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"strings"
	"time"

	"github.com/enact/matchmaker/internal/api"
	"github.com/enact/matchmaker/internal/consumer"
	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/ownership"
	"github.com/enact/matchmaker/internal/readmodel"
	"github.com/enact/matchmaker/internal/relay"
	"github.com/enact/matchmaker/internal/sim"
	"github.com/enact/matchmaker/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx)
	if err != nil {
		log.Fatalf("connect stores: %v", err)
	}
	defer st.Close()

	m := matching.New(st)
	brokers := kafkaBrokers()

	// Create Kafka topics with the CORRECT partition counts (12) BEFORE anything can
	// auto-create them at the broker default of 1 — otherwise partitioned ownership (§11)
	// silently collapses to a single partition. Idempotent; logs and continues if Kafka is down.
	if err := relay.EnsureTopics(ctx, brokers); err != nil {
		log.Printf("ensure topics: %v (continuing; ownership needs 12 partitions)", err)
	}

	// Partitioned ownership (§11): join the "matcher-nodes" consumer group; Kafka assigns this
	// node a subset of the 12 partitions. The deadline loop only processes lobbies this node
	// owns; on a node crash, Kafka rebalances and a survivor inherits the partitions and their
	// durable Redis deadlines. Fails open to single-node (owns everything) if Kafka is absent.
	nid := nodeID()
	owner, err := ownership.New(nid, brokers, relay.Topic)
	if err != nil {
		log.Printf("ownership: %v (running single-node, owns all)", err)
		owner = nil
	} else {
		go owner.Run(ctx)
		m.SetOwnershipFilter(owner.Owns)
	}
	log.Printf("matcher node id = %s", nid)

	// Deadline poll loop: launches lobbies on their decaying-floor schedule (§3.2).
	// Runs as a goroutine; deadlines live in Redis so this survives restarts (§11.2).
	go m.RunDeadlineLoop(ctx)

	// Reaper loop: declares players dead when their heartbeat lapses and cleans them up (§7).
	go m.RunReaperLoop(ctx)

	// Completion loop: ~10 min after a match launches, re-queue its players (and re-form
	// parties as they were) so the population cycles continuously.
	go m.RunCompletionLoop(ctx)

	// Read model: background poller that caches the dashboard snapshot (§8.4), so dashboard
	// reads never touch the write hot path. Step 4 swaps the feeder for a Kafka consumer.
	rm := readmodel.New(st)
	go rm.Run(ctx, 1*time.Second)

	// Outbox relay: publishes committed outbox events to Kafka (§9).
	rl := relay.New(st, brokers)
	go rl.Run(ctx)

	// Two INDEPENDENT Kafka consumers of the same topic (multi-consumer fan-out, §9.1):
	//   - allocator: "provisions a game server" per match, idempotent (dedup on lobby_id).
	//   - eventlog:  a ring buffer of recent events for the dashboard (its own offset).
	alloc := consumer.NewAllocator(brokers, relay.Topic)
	// Wrap the allocator with retry-topic + DLQ handling + fault injection (§10.2), so the demo
	// can force transient/poison failures and watch retry->DLQ live.
	retryAlloc := consumer.NewRetryingAllocator(brokers, alloc)
	go retryAlloc.Run(ctx)
	evlog := consumer.NewEventLog(brokers, relay.Topic)
	go evlog.Run(ctx)

	// Load simulator / chaos controller for the demo.
	simulator := sim.New(m)

	srv := &http.Server{
		Addr:    announcedAddr(),
		Handler: api.New(m, rm, simulator, retryAlloc, evlog, owner, nid).Routes(),
	}

	go func() {
		log.Printf("matchmaker listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func announcedAddr() string {
	if a := os.Getenv("ENACT_HTTP_ADDR"); a != "" {
		return a
	}
	return ":8080"
}

func kafkaBrokers() []string {
	if b := os.Getenv("ENACT_KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"localhost:9092"}
}

// nodeID identifies this matcher instance (shown on the dashboard so you can see which node
// owns what and which one you killed). From env, else derived from the HTTP addr.
func nodeID() string {
	if id := os.Getenv("ENACT_NODE_ID"); id != "" {
		return id
	}
	return "node" + announcedAddr() // e.g. "node:8080"
}
