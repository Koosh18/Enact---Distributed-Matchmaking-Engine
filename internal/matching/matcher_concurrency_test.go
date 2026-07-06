package matching_test

// ─────────────────────────────────────────────────────────────────────────────
//  THE PROOF (DESIGN.md §14, Tier 0 deliverable).
//
//  This test is the ADVERSARIAL JUDGE of the code you write in matcher.go.
//  It fires thousands of concurrent joins and then asserts the invariants that a
//  naive SELECT-then-UPDATE would violate. If your atomic conditional writes are
//  correct, this passes. If there is ANY read-modify-write window, it will find it.
//
//  This test IS your interview artifact: "here is a test proving zero oversized
//  squads and zero double-launches under 10k concurrent joins."
//
//  It is an INTEGRATION test — it needs Postgres + Redis up (docker compose up) and
//  a fresh schema (go run scripts/migrate.go). It is skipped unless ENACT_IT=1, so
//  `go test ./...` stays green before infra exists.
//
//  Run it:
//     docker compose up -d
//     go run scripts/migrate.go
//     ENACT_IT=1 go test ./internal/matching -run TestConcurrentJoins -v
// ─────────────────────────────────────────────────────────────────────────────

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/store"
)

func requireIntegration(t *testing.T) *store.Store {
	t.Helper()
	if os.Getenv("ENACT_IT") != "1" {
		t.Skip("integration test; set ENACT_IT=1 with postgres+redis up")
	}
	st, err := store.Open(context.Background())
	if err != nil {
		t.Fatalf("open stores (is `docker compose up` running + migrated?): %v", err)
	}
	return st
}

func TestConcurrentJoins(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()

	// Clean slate so counts are deterministic.
	flushRedis(t, st)
	truncatePG(t, st)

	m := matching.New(st)

	const players = 10_000
	const region = "us-east"
	const mmr = 1600 // all land in the same rank bucket => MAXIMUM contention on shared squads/lobbies

	var launched int64
	var joined int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, 256) // cap concurrency so we don't exhaust local fds

	for i := 0; i < players; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			pid := fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
			res, err := m.Join(context.Background(), pid, region, mmr)
			if err != nil {
				t.Errorf("join %d: %v", i, err)
				return
			}
			atomic.AddInt64(&joined, 1)
			if res.Launched {
				atomic.AddInt64(&launched, 1)
			}
		}(i)
	}
	wg.Wait()

	t.Logf("joined=%d launched_lobbies=%d", joined, launched)

	// ── INVARIANT 1: no squad ever exceeds SquadCapacity.
	assertNoSquadOversized(t, st)

	// ── INVARIANT 2: no lobby launched more than once (matches.lobby_id is UNIQUE,
	//    but we also assert the Postgres 'launched' count matches distinct matches).
	assertNoDoubleLaunch(t, st)

	// ── INVARIANT 3: no player is in more than one squad.
	assertNoPlayerInTwoSquads(t, st, players)
}

// ── invariant checks (helpers). These read the raw stores directly, on purpose:
//    the test must NOT trust the matcher's own bookkeeping — it audits the ground truth.

func assertNoSquadOversized(t *testing.T, st *store.Store) {
	t.Helper()
	ctx := context.Background()
	// Every squad:{id}:count key must be <= SquadCapacity.
	iter := st.Redis.Scan(ctx, 0, "squad:*:count", 1000).Iterator()
	var checked int
	for iter.Next(ctx) {
		key := iter.Val()
		n, err := st.Redis.Get(ctx, key).Int()
		if err != nil {
			t.Fatalf("read %s: %v", key, err)
		}
		if n > matching.SquadCapacity {
			t.Errorf("OVERSIZED SQUAD %s has %d members (max %d) — atomicity broken",
				key, n, matching.SquadCapacity)
		}
		checked++
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("scan squads: %v", err)
	}
	if checked == 0 {
		t.Errorf("no squads found — did Join create any? (implementation incomplete?)")
	}
	t.Logf("checked %d squads, none oversized", checked)
}

func assertNoDoubleLaunch(t *testing.T, st *store.Store) {
	t.Helper()
	ctx := context.Background()
	var launchedLobbies, distinctMatches int
	if err := st.PG.QueryRow(ctx,
		`SELECT count(*) FROM lobbies WHERE status='launched'`).Scan(&launchedLobbies); err != nil {
		t.Fatalf("count launched: %v", err)
	}
	if err := st.PG.QueryRow(ctx,
		`SELECT count(DISTINCT lobby_id) FROM matches`).Scan(&distinctMatches); err != nil {
		t.Fatalf("count matches: %v", err)
	}
	if launchedLobbies != distinctMatches {
		t.Errorf("DOUBLE LAUNCH: %d lobbies launched but %d distinct match rows — idempotency broken",
			launchedLobbies, distinctMatches)
	}
	t.Logf("launched=%d distinct matches=%d (equal => launch-once holds)", launchedLobbies, distinctMatches)
}

func assertNoPlayerInTwoSquads(t *testing.T, st *store.Store, players int) {
	t.Helper()
	ctx := context.Background()
	seen := make(map[string]string)
	iter := st.Redis.Scan(ctx, 0, "squad:*:members", 1000).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		members, err := st.Redis.SMembers(ctx, key).Result()
		if err != nil {
			t.Fatalf("smembers %s: %v", key, err)
		}
		for _, pid := range members {
			if other, dup := seen[pid]; dup {
				t.Errorf("PLAYER %s in TWO squads: %s and %s", pid, other, key)
			}
			seen[pid] = key
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("scan members: %v", err)
	}
	t.Logf("distinct players placed in a squad: %d", len(seen))
}

func flushRedis(t *testing.T, st *store.Store) {
	t.Helper()
	if err := st.Redis.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
}

func truncatePG(t *testing.T, st *store.Store) {
	t.Helper()
	_, err := st.PG.Exec(context.Background(),
		`TRUNCATE players, lobbies, matches`)
	if err != nil {
		t.Fatalf("truncate pg: %v", err)
	}
}
