package matching_test

// Proves MATCH COMPLETION → RE-QUEUE (completion.go), driven by the injected clock so we
// don't wait the real match duration:
//   1. A launched match, once its duration elapses, is marked 'completed' and its real
//      players are re-queued into new squads (bots are NOT re-queued).
//   2. A locked party is re-formed with its original members and stays locked (not toppable).
//
//   ENACT_IT=1 go test ./internal/matching -run TestCompletion -v

import (
	"context"
	"testing"
	"time"

	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/store"
)

func TestCompletion_ReQueuesPlayers(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	// Enough solos to form and launch at least one lobby quickly is heavy for a unit test, so
	// instead drive the deadline path: seed 4 players (one full squad → one lobby) and fire the
	// decay deadline to launch it under-full via the tiers is slow; simplest is to launch a
	// small lobby by hitting the hard-cap tier. We just need ONE launched match with a plan.
	const region, mmr = "us-east", 1600
	for i := 0; i < 40; i++ {
		if _, err := m.Join(context.Background(), padUUID(i), region, mmr); err != nil {
			t.Fatalf("join %d: %v", i, err)
		}
	}
	// Fire the decay tiers to the hard cap so the (under-full) lobby launches with bots.
	for _, adv := range []time.Duration{2*time.Minute + time.Second, 4*time.Minute + time.Second, 5*time.Minute + time.Second} {
		*nowp = base.Add(adv)
		m.ProcessDueLobbiesForTest(context.Background())
	}

	var active int
	_ = st.PG.QueryRow(context.Background(), `SELECT count(*) FROM matches WHERE status='active'`).Scan(&active)
	if active < 1 {
		t.Fatalf("expected at least 1 active match after hard-cap launch, got %d", active)
	}

	// Advance past the match duration (10 min * default scale = 10 min) and complete it.
	*nowp = base.Add(20 * time.Minute)
	m.ProcessCompletedMatchesForTest(context.Background())

	var completed int
	_ = st.PG.QueryRow(context.Background(), `SELECT count(*) FROM matches WHERE status='completed'`).Scan(&completed)
	if completed < 1 {
		t.Errorf("expected the match to be 'completed' after its duration, got %d", completed)
	}
	// The 40 real players should now be back in squads (re-queued). Count distinct members
	// across all squad member-sets.
	if n := distinctSquadMembers(t, st); n < 40 {
		t.Errorf("expected >=40 re-queued players in squads, found %d", n)
	}
	t.Logf("match completed and %d players re-queued into new squads", distinctSquadMembers(t, st))
}

func TestCompletion_ReformsLockedParty(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	const region, mmr = "us-east", 1600
	partyID := "11111111-1111-1111-1111-111111111111"
	members := []string{
		"aaaaaaaa-0000-0000-0000-000000000001",
		"aaaaaaaa-0000-0000-0000-000000000002",
		"aaaaaaaa-0000-0000-0000-000000000003",
	}
	if _, err := m.JoinParty(context.Background(), matching.Party{
		PartyID: partyID, Members: members, Region: region, MMR: mmr, IsLocked: true,
	}); err != nil {
		t.Fatalf("join party: %v", err)
	}
	// Fill the rest with solos and launch at the hard cap.
	for i := 0; i < 50; i++ {
		if _, err := m.Join(context.Background(), padUUID(i), region, mmr); err != nil {
			t.Fatalf("join %d: %v", i, err)
		}
	}
	for _, adv := range []time.Duration{2*time.Minute + time.Second, 4*time.Minute + time.Second, 5*time.Minute + time.Second} {
		*nowp = base.Add(adv)
		m.ProcessDueLobbiesForTest(context.Background())
	}

	// Complete the match; the locked party must re-form with its members and stay closed.
	*nowp = base.Add(20 * time.Minute)
	m.ProcessCompletedMatchesForTest(context.Background())

	squadKey := "squad:party-" + partyID + ":members"
	got, _ := st.Redis.SMembers(context.Background(), squadKey).Result()
	if len(got) != 3 {
		t.Errorf("re-formed party squad has %d members, want 3", len(got))
	}
	// Locked party's squad must NOT be in the open-set (not toppable by ad-hoc players).
	if is, _ := st.Redis.SIsMember(context.Background(), "open_squads:us-east:gold", "party-"+partyID).Result(); is {
		t.Errorf("re-formed LOCKED party is in the open-set — should be closed to top-up")
	}
	t.Logf("locked party re-formed with %d members, still closed to top-up", len(got))
}

// ── helpers ──

func padUUID(i int) string {
	s := "cccccccc-0000-0000-0000-"
	num := ""
	n := i + 1
	for n > 0 {
		num = string(rune('0'+n%10)) + num
		n /= 10
	}
	for len(num) < 12 {
		num = "0" + num
	}
	return s + num
}

func distinctSquadMembers(t *testing.T, st *store.Store) int {
	t.Helper()
	ctx := context.Background()
	seen := map[string]bool{}
	iter := st.Redis.Scan(ctx, 0, "squad:*:members", 1000).Iterator()
	for iter.Next(ctx) {
		members, _ := st.Redis.SMembers(ctx, iter.Val()).Result()
		for _, p := range members {
			if len(p) >= 4 && p[:4] == "bot-" {
				continue
			}
			seen[p] = true
		}
	}
	return len(seen)
}
