// Package sim is an in-service load simulator + chaos controller for the demo (DESIGN.md §14,
// §27 demo). It spawns fake players (join + periodic heartbeat) and can "kill" a player by
// stopping its heartbeat — which makes the reaper (§7) reap it, driving the disconnect path
// live. This is also the honest "how do you prove it behaves under load" instrument.
package sim

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/enact/matchmaker/internal/matching"
)

// simPlayer is one fake player's control handle. Cancelling stop ends its heartbeat loop.
type simPlayer struct {
	id   string
	stop context.CancelFunc
}

type Simulator struct {
	m   *matching.Matcher
	mu  sync.Mutex
	all map[string]*simPlayer // active sim players by id
	seq int
}

func New(m *matching.Matcher) *Simulator {
	return &Simulator{m: m, all: map[string]*simPlayer{}}
}

var Regions = []string{"us-east", "us-west", "eu-west", "ap-south"}

// bucketMMR maps a rank bucket name to a representative MMR (matching.RankBucket thresholds).
var bucketMMR = map[string]int{"bronze": 500, "silver": 1200, "gold": 1600, "diamond": 2400}

// Spawn creates n fake players spread across ALL regions/buckets (random), then heartbeating.
func (s *Simulator) Spawn(ctx context.Context, n int) int {
	return s.spawn(ctx, n, "", "")
}

// SpawnInto creates n players in a SPECIFIC region and/or bucket (empty = random for that
// dimension). Lets the demo target a partition and watch it fill in isolation.
func (s *Simulator) SpawnInto(ctx context.Context, n int, region, bucket string) int {
	return s.spawn(ctx, n, region, bucket)
}

func (s *Simulator) spawn(ctx context.Context, n int, fixedRegion, fixedBucket string) int {
	buckets := []string{"bronze", "silver", "gold", "diamond"}
	spawned := 0
	for i := 0; i < n; i++ {
		s.mu.Lock()
		s.seq++
		seq := s.seq
		s.mu.Unlock()
		// Put the varying part in the LEADING bytes too, so short-display (first 8 chars) is
		// still distinct per player. Encode the sequence hex across the first group + node.
		id := fmt.Sprintf("%08x-0000-4000-8000-%012x", uint32(seq), seq)

		region := fixedRegion
		if region == "" {
			region = Regions[seq%len(Regions)]
		}
		bucket := fixedBucket
		if bucket == "" {
			bucket = buckets[seq%len(buckets)]
		}
		mmr := bucketMMR[bucket]

		if _, err := s.m.Join(ctx, id, region, mmr); err != nil {
			continue
		}
		pctx, cancel := context.WithCancel(context.Background())
		s.mu.Lock()
		s.all[id] = &simPlayer{id: id, stop: cancel}
		s.mu.Unlock()
		go s.heartbeatLoop(pctx, id)
		spawned++
	}
	return spawned
}

// heartbeatLoop keeps a sim player alive until its context is cancelled (killed).
func (s *Simulator) heartbeatLoop(ctx context.Context, id string) {
	t := time.NewTicker(8 * time.Second) // < 30s reaper timeout, so a live player never lapses
	defer t.Stop()
	_ = s.m.Heartbeat(context.Background(), id) // immediate first beat
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.m.Heartbeat(context.Background(), id); err != nil {
				return
			}
		}
	}
}

// KillOne kills one arbitrary active sim player (chaos), immediately. Returns the killed id.
func (s *Simulator) KillOne(ctx context.Context) string {
	s.mu.Lock()
	var id string
	for k := range s.all {
		id = k
		break
	}
	if id != "" {
		s.all[id].stop()
		delete(s.all, id)
	}
	s.mu.Unlock()
	if id != "" {
		_ = s.m.ForceDisconnect(ctx, id) // instant effect for the interactive demo
	}
	return id
}

// Kill kills a SPECIFIC player by id: stops its heartbeat AND runs the disconnect now, so the
// UI sees the effect immediately (rather than after the ~30s reaper timeout).
func (s *Simulator) Kill(ctx context.Context, id string) bool {
	s.mu.Lock()
	p, ok := s.all[id]
	if ok {
		p.stop()
		delete(s.all, id)
	}
	s.mu.Unlock()
	// Even if it wasn't a tracked sim player (e.g. a real client), force the disconnect.
	_ = s.m.ForceDisconnect(ctx, id)
	return ok
}

// Active returns how many sim players are currently heartbeating.
func (s *Simulator) Active() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.all)
}
