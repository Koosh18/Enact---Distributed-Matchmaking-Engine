// Package ownership implements PARTITIONED OWNERSHIP for multi-node matchers (DESIGN.md §11).
//
// THE PROBLEM: with N matcher nodes, if every node polls the global deadline/reaper ZSETs,
// they all do redundant work and race on every claim. We want each node to OWN a disjoint
// slice of lobbies, and on a node crash the survivors to take over its slice.
//
// THE MECHANISM (reuse, don't reinvent): lobbies are keyed into 12 Kafka partitions by
// hash(lobby_id) (§10.1). We let Kafka's CONSUMER GROUP assign partitions: each node joins the
// group "matcher-nodes" on match-lifecycle; Kafka gives it a subset of the 12 partitions and
// REBALANCES when a node joins/leaves. A node owns exactly the lobbies whose
// hash(lobby_id) % 12 lands in its assigned partitions. Kill a node -> Kafka rebalances (after
// the session timeout) -> a survivor inherits its partitions -> picks up its orphaned
// deadlines from the durable Redis ZSET (§11.2). One mechanism (Kafka partitioning) solves
// BOTH ordering AND ownership. No separate lock service (etcd/ZooKeeper).
//
// SAFETY (rebalance gap / zombie owners): ownership decides WHO DOES THE WORK, not
// correctness. If two nodes briefly both think they own a lobby (rebalance race / GC pause),
// the launch is an idempotent conditional write (§4.4): the zombie's launch matches zero rows
// and no-ops. So no fencing tokens needed; idempotency is the backstop (§11.3).
//
// We use kafka-go's low-level ConsumerGroup (not the Reader) specifically because it EXPOSES
// the partition assignment (Generation.Assignments); the high-level group Reader hides it.
package ownership

import (
	"context"
	"hash/fnv"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

const NumPartitions = 12 // must match the match-lifecycle topic partition count (§10.1)

type Owner struct {
	nodeID string
	topic  string
	cg     *kafka.ConsumerGroup

	mu    sync.RWMutex
	owned map[int]bool
	ready bool // have we received our first assignment yet?
}

func New(nodeID string, brokers []string, topic string) (*Owner, error) {
	cg, err := kafka.NewConsumerGroup(kafka.ConsumerGroupConfig{
		ID:      "matcher-nodes",
		Brokers: brokers,
		Topics:  []string{topic},
		// RoundRobin spreads ALL of a topic's partitions across members (Range can leave a
		// member with none when partitions >> members unevenly). We want an even split.
		GroupBalancers: []kafka.GroupBalancer{kafka.RoundRobinGroupBalancer{}},
		// Re-trigger a rebalance if the topic's partition count changes after we join, so we
		// don't get stuck having only seen a subset of partitions at join time.
		WatchPartitionChanges: true,
		// A modestly short session timeout so a killed node is detected reasonably fast for the
		// demo, but well above kafka-go's coordinator round-trip (10s is the safe floor).
		SessionTimeout:    10 * time.Second,
		HeartbeatInterval: 3 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	return &Owner{nodeID: nodeID, topic: topic, cg: cg, owned: map[int]bool{}}, nil
}

// Run joins the group and, on every rebalance (new Generation), updates which partitions this
// node owns. Blocks until ctx is cancelled. Each Generation IS a rebalance: when a node dies,
// the survivors get a new Generation with the dead node's partitions redistributed.
func (o *Owner) Run(ctx context.Context) {
	defer o.cg.Close()
	for {
		gen, err := o.cg.Next(ctx) // blocks until we're assigned a generation (or ctx done)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("ownership[%s]: next generation: %v", o.nodeID, err)
			continue
		}
		parts := map[int]bool{}
		for _, a := range gen.Assignments[o.topic] {
			parts[a.ID] = true
		}
		o.mu.Lock()
		o.owned = parts
		o.ready = true
		o.mu.Unlock()
		log.Printf("ownership[%s]: assigned partitions %v (rebalance)", o.nodeID, sortedKeys(parts))

		// A Generation must be "used" or its heartbeat stops and Kafka evicts us. Start a
		// no-op task per assignment that just blocks until the next rebalance / shutdown.
		gen.Start(func(gctx context.Context) { <-gctx.Done() })
	}
}

// Owns reports whether this node currently owns the lobby (by hash-partition). Before the
// first assignment (solo startup / mid-join) we own EVERYTHING, so a solo node isn't paralyzed
// — the atomic claim still prevents any double-processing if that assumption is briefly wrong.
func (o *Owner) Owns(lobbyID string) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if !o.ready || len(o.owned) == 0 {
		return true
	}
	return o.owned[PartitionFor(lobbyID)]
}

// OwnedPartitions returns the currently-owned partition numbers (for the dashboard).
func (o *Owner) OwnedPartitions() []int {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return sortedKeys(o.owned)
}

func (o *Owner) NodeID() string { return o.nodeID }

// PartitionFor mirrors kafka-go's Hash balancer: fnv-1a(key) % numPartitions. This MUST match
// how the relay keys messages, so ownership-by-partition aligns with the event log's layout.
func PartitionFor(lobbyID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(lobbyID))
	// EXACTLY kafka-go's Hash balancer math (int32 cast + abs via negation), so ownership
	// aligns with how the relay actually keyed the message onto a partition.
	p := int32(h.Sum32()) % int32(NumPartitions)
	if p < 0 {
		p = -p
	}
	return int(p)
}

func sortedKeys(m map[int]bool) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}
