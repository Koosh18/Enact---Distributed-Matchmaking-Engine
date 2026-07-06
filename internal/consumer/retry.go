package consumer

// RETRY TOPIC + DLQ (DESIGN.md §10.2). Different stages, different behavior:
//   - transient failure  -> RETRY topic (auto re-attempt with backoff); commit the original
//     offset so the main partition's head advances (NO head-of-line blocking).
//   - retry-exhausted     -> DLQ (quarantine; do NOT auto-retry; a human/dashboard inspects).
// They can't be the same place: one auto-retries, the other deliberately stops.
//
// A message carries a "retry-count" header; each failed attempt bumps it and re-publishes to
// the retry topic until maxRetries, then it goes to the DLQ. Consumers stay idempotent, so a
// message re-delivered through retries is applied at most once in EFFECT.

import (
	"context"
	"log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	RetryTopic = "match-lifecycle.retry"
	DLQTopic   = "match-lifecycle.dlq"
	maxRetries = 3
)

// FaultInjector lets the demo force failures so retry/DLQ are observable. Set via HTTP.
type FaultInjector struct {
	transient atomic.Int64 // next N messages fail transiently (then succeed on retry)
	poison    atomic.Int64 // next N messages are poison (fail forever -> DLQ)
}

func (f *FaultInjector) InjectTransient(n int) { f.transient.Store(int64(n)) }
func (f *FaultInjector) InjectPoison(n int)    { f.poison.Store(int64(n)) }

// classify decides an attempt's fate. Returns "" for success, "transient", or "poison".
func (f *FaultInjector) classify() string {
	if f.poison.Load() > 0 {
		f.poison.Add(-1)
		return "poison"
	}
	if f.transient.Load() > 0 {
		f.transient.Add(-1)
		return "transient"
	}
	return ""
}

// RetryingAllocator wraps allocation with retry-topic + DLQ handling and fault injection.
type RetryingAllocator struct {
	brokers []string
	alloc   *Allocator
	faults  *FaultInjector
	writer  *kafka.Writer

	mu      sync.Mutex
	dlq     []DLQItem
	retried int64
}

type DLQItem struct {
	LobbyID string `json:"lobby_id"`
	Reason  string `json:"reason"`
	AtUnix  int64  `json:"at_unix"`
}

func NewRetryingAllocator(brokers []string, alloc *Allocator) *RetryingAllocator {
	return &RetryingAllocator{
		brokers: brokers, alloc: alloc, faults: &FaultInjector{},
		writer: &kafka.Writer{Addr: kafka.TCP(brokers...), Balancer: &kafka.Hash{}},
	}
}

func (ra *RetryingAllocator) Faults() *FaultInjector { return ra.faults }

// Run consumes the MAIN topic and (in a second goroutine) the RETRY topic. A transient failure
// on either goes back to the retry topic (bumped count); poison / exhausted goes to the DLQ.
func (ra *RetryingAllocator) Run(ctx context.Context) {
	go ra.consume(ctx, ra.alloc.topic, "alloc-main")
	go ra.consume(ctx, RetryTopic, "alloc-retry")
	<-ctx.Done()
	_ = ra.writer.Close()
}

func (ra *RetryingAllocator) consume(ctx context.Context, topic, group string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: ra.brokers, Topic: topic, GroupID: group, StartOffset: kafka.FirstOffset,
	})
	defer r.Close()
	for {
		msg, err := r.ReadMessage(ctx) // commits offset on return => head advances even on failure
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(300 * time.Millisecond)
			continue
		}
		ra.process(ctx, msg)
	}
}

func (ra *RetryingAllocator) process(ctx context.Context, msg kafka.Message) {
	retryCount := 0
	for _, h := range msg.Headers {
		if h.Key == "retry-count" {
			retryCount, _ = strconv.Atoi(string(h.Value))
		}
	}

	switch ra.faults.classify() {
	case "poison":
		ra.toDLQ(ctx, msg, "poison (fails forever)")
		return
	case "transient":
		if retryCount >= maxRetries {
			ra.toDLQ(ctx, msg, "retries exhausted")
			return
		}
		ra.toRetry(ctx, msg, retryCount+1)
		return
	}
	// success: do the real (idempotent) allocation.
	ra.alloc.handle(msg)
}

// toRetry re-publishes to the retry topic with an incremented count, then the original offset
// is committed by the reader loop (so the main partition is NOT blocked — §10.2).
func (ra *RetryingAllocator) toRetry(ctx context.Context, msg kafka.Message, count int) {
	atomic.AddInt64(&ra.retried, 1)
	log.Printf("allocator: transient fail lobby=%s -> retry topic (attempt %d)", keyShort(msg.Key), count)
	_ = ra.writer.WriteMessages(ctx, kafka.Message{
		Topic: RetryTopic, Key: msg.Key, Value: msg.Value,
		Headers: []kafka.Header{{Key: "retry-count", Value: []byte(strconv.Itoa(count))}},
	})
}

// toDLQ quarantines a message: publish to the DLQ, record it for the dashboard, and (offset
// already committed by the reader) let the partition proceed. NOT retried.
func (ra *RetryingAllocator) toDLQ(ctx context.Context, msg kafka.Message, reason string) {
	log.Printf("allocator: DLQ lobby=%s reason=%q", keyShort(msg.Key), reason)
	_ = ra.writer.WriteMessages(ctx, kafka.Message{Topic: DLQTopic, Key: msg.Key, Value: msg.Value})
	ra.mu.Lock()
	ra.dlq = append(ra.dlq, DLQItem{LobbyID: string(msg.Key), Reason: reason, AtUnix: time.Now().Unix()})
	if len(ra.dlq) > 50 {
		ra.dlq = ra.dlq[len(ra.dlq)-50:]
	}
	ra.mu.Unlock()
}

func (ra *RetryingAllocator) Stats() (provisioned int, retried int64, dlq []DLQItem) {
	ra.mu.Lock()
	defer ra.mu.Unlock()
	out := make([]DLQItem, len(ra.dlq))
	copy(out, ra.dlq)
	return ra.alloc.Stats(), atomic.LoadInt64(&ra.retried), out
}

func keyShort(k []byte) string {
	s := string(k)
	if len(s) > 8 {
		return s[:8]
	}
	return s
}
