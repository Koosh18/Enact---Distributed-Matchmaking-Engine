package matching_test

// Proves HEARTBEAT liveness + the REAPER (heartbeat.go), driven by the injected clock:
//   1. A player who keeps beating is NOT reaped; a player who goes silent IS.
//   2. Reaping removes the player from their squad and decrements the squad count.
//   3. Reaping is idempotent — a player reaped twice doesn't drive the count negative.
//
//   ENACT_IT=1 go test ./internal/matching -run TestHeartbeat -v

import (
	"context"
	"testing"
	"time"

	"github.com/enact/matchmaker/internal/matching"
)

func TestHeartbeat_SilentPlayerReaped_BeatingPlayerSurvives(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	// Two players join the SAME squad (same region/bucket, joined back-to-back so they land
	// together while the squad has room).
	alive := "aaaaaaaa-0000-0000-0000-000000000001"
	silent := "bbbbbbbb-0000-0000-0000-000000000002"
	r1, err := m.Join(context.Background(), alive, "us-east", 1600)
	if err != nil {
		t.Fatalf("join alive: %v", err)
	}
	r2, err := m.Join(context.Background(), silent, "us-east", 1600)
	if err != nil {
		t.Fatalf("join silent: %v", err)
	}
	if r1.SquadID != r2.SquadID {
		t.Fatalf("expected both players in same squad, got %s and %s", r1.SquadID, r2.SquadID)
	}
	squadID := r1.SquadID

	countKey := "squad:" + squadID + ":count"
	if n, _ := st.Redis.Get(context.Background(), countKey).Int(); n != 2 {
		t.Fatalf("squad count=%d, want 2 before reaping", n)
	}

	// Advance clock past the heartbeat timeout (30s). BUT `alive` sends a fresh heartbeat
	// right before we reap; `silent` does not.
	*nowp = base.Add(hbTimeoutForTest() + time.Second)
	if err := m.Heartbeat(context.Background(), alive); err != nil { // refresh only `alive`
		t.Fatalf("heartbeat: %v", err)
	}

	m.ReapDeadPlayersForTest(context.Background())

	// `silent` must be gone from the squad; `alive` must remain; count == 1.
	if is, _ := st.Redis.SIsMember(context.Background(), "squad:"+squadID+":members", silent).Result(); is {
		t.Errorf("silent player still in squad — reaper failed to remove them")
	}
	if is, _ := st.Redis.SIsMember(context.Background(), "squad:"+squadID+":members", alive).Result(); !is {
		t.Errorf("alive player was wrongly reaped despite heartbeating")
	}
	if n, _ := st.Redis.Get(context.Background(), countKey).Int(); n != 1 {
		t.Errorf("squad count=%d after reaping 1 of 2, want 1", n)
	}
	t.Logf("silent player reaped, alive player retained, count=1")
}

func TestHeartbeat_ReapIdempotent(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	p := "cccccccc-0000-0000-0000-000000000001"
	r, err := m.Join(context.Background(), p, "us-east", 1600)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	countKey := "squad:" + r.SquadID + ":count"

	// Let it lapse and reap.
	*nowp = base.Add(hbTimeoutForTest() + time.Second)
	m.ReapDeadPlayersForTest(context.Background())
	// Re-arm the SAME player's deadline in the past and reap AGAIN (simulate a double-reap).
	if err := m.Heartbeat(context.Background(), p); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	*nowp = base.Add(2*hbTimeoutForTest() + 2*time.Second)
	m.ReapDeadPlayersForTest(context.Background())

	// Count must be 0, never negative.
	n, _ := st.Redis.Get(context.Background(), countKey).Int()
	if n < 0 {
		t.Errorf("squad count went NEGATIVE (%d) — reap not idempotent", n)
	}
	t.Logf("double-reap left count=%d (>=0, idempotent)", n)
}

// hbTimeoutForTest returns the package's heartbeat timeout for use in tests. It mirrors the
// unexported hbTimeout constant; kept here so the test doesn't depend on internal symbols.
func hbTimeoutForTest() time.Duration { return 30 * time.Second }
