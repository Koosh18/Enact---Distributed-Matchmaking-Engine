package matching_test

// Proves fillSquad's atomicity in ISOLATION (before the lobby stage exists).
// Two scenarios that a naive SELECT-then-UPDATE would fail:
//   1. Oversell: 100 goroutines race to join the SAME squad -> exactly 4 succeed, count==4.
//   2. Idempotency: the same player joins the same squad 50x concurrently -> count stays 1.
//
//   docker compose up -d && go run scripts/migrate.go
//   ENACT_IT=1 go test ./internal/matching -run TestFillSquad -v

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/enact/matchmaker/internal/matching"
)

func TestFillSquad_NoOversell(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	m := matching.New(st)

	const squadID = "squad-under-test"
	const contenders = 100 // WAY more than capacity, all hitting ONE squad = max contention

	var accepted, rejected int64
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			pid := fmt.Sprintf("player-%03d", i) // all DISTINCT players
			full, err := m.FillSquadForTest(context.Background(), squadID, pid)
			if err == matching.ErrFull {
				atomic.AddInt64(&rejected, 1)
				return
			}
			if err != nil {
				t.Errorf("fillSquad: %v", err)
				return
			}
			atomic.AddInt64(&accepted, 1)
			_ = full
		}(i)
	}
	wg.Wait()

	// EXACTLY capacity should be accepted; the rest rejected with ErrFull.
	if accepted != matching.SquadCapacity {
		t.Errorf("accepted=%d, want exactly %d (oversell or under-fill!)", accepted, matching.SquadCapacity)
	}
	if rejected != contenders-matching.SquadCapacity {
		t.Errorf("rejected=%d, want %d", rejected, contenders-matching.SquadCapacity)
	}
	// Ground truth in Redis: count must be exactly capacity, members set size == capacity.
	n, _ := st.Redis.Get(context.Background(), "squad:"+squadID+":count").Int()
	if n != matching.SquadCapacity {
		t.Errorf("redis count=%d, want %d — ATOMICITY BROKEN", n, matching.SquadCapacity)
	}
	members, _ := st.Redis.SCard(context.Background(), "squad:"+squadID+":members").Result()
	if members != int64(matching.SquadCapacity) {
		t.Errorf("redis members=%d, want %d", members, matching.SquadCapacity)
	}
	t.Logf("accepted=%d rejected=%d count=%d members=%d", accepted, rejected, n, members)
}

func TestFillSquad_Idempotent(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	m := matching.New(st)

	const squadID = "squad-idempotent"
	const sameJoins = 50

	var wg sync.WaitGroup
	for i := 0; i < sameJoins; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// SAME player, many times, concurrently: must NOT double-count.
			_, err := m.FillSquadForTest(context.Background(), squadID, "the-same-player")
			if err != nil && err != matching.ErrFull {
				t.Errorf("fillSquad: %v", err)
			}
		}()
	}
	wg.Wait()

	n, _ := st.Redis.Get(context.Background(), "squad:"+squadID+":count").Int()
	if n != 1 {
		t.Errorf("count=%d after %d joins of the SAME player, want 1 — idempotency broken", n, sameJoins)
	}
	t.Logf("same player joined %dx concurrently, count=%d (want 1)", sameJoins, n)
}
