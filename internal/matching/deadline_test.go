package matching_test

// Proves the DECAYING-FLOOR TIMER (deadline.go) using an INJECTED CLOCK so we exercise
// 2/4/5-minute tiers in milliseconds — no real waiting.
//
//   1. Below floor at tier-0 deadline => lobby does NOT launch, advances to next tier.
//   2. Meets floor at a tier deadline => lobby launches.
//   3. Reaches the 5-min hard cap under floor => bot-backfill to 50, launch, bot_count recorded.
//
//   ENACT_IT=1 go test ./internal/matching -run TestDeadline -v

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/store"
)

// seedLobbyWithPlayers joins `n` distinct solo players into one region:bucket, which the
// matcher packs into squads and a lobby. Returns after all joins. Because n may not be a
// multiple of 4 or 100, the final lobby can be partially full — exactly what we want to test.
func seedLobbyWithPlayers(t *testing.T, m *matching.Matcher, region string, mmr, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		pid := fmt.Sprintf("%08d-0000-0000-0000-000000000000", i)
		if _, err := m.Join(context.Background(), pid, region, mmr); err != nil {
			t.Fatalf("join %d: %v", i, err)
		}
	}
}

func TestDeadline_BelowFloor_AdvancesTier(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	// Controllable clock, starts at a fixed instant.
	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	// Seed 40 players (< tier-0 floor of 75). They form 10 squads in one lobby (40/4=10).
	seedLobbyWithPlayers(t, m, "us-east", 1600, 40)

	// Find the (single) filling lobby.
	lobbyID := singleFillingLobby(t, st)

	// Advance clock past tier-0 (2 min) and fire deadlines.
	*nowp = base.Add(2*time.Minute + time.Second)
	m.ProcessDueLobbiesForTest(context.Background())

	// Below floor => must NOT have launched; must still be 'filling'; tier advanced to 1.
	if s := lobbyStatus(t, st, lobbyID); s != "filling" {
		t.Errorf("status=%q, want 'filling' (40<75 should not launch)", s)
	}
	tier, _ := st.Redis.HGet(context.Background(), "lobby:"+lobbyID+":meta", "tier").Int()
	if tier != 1 {
		t.Errorf("tier=%d, want 1 (should have advanced past tier 0)", tier)
	}
	t.Logf("40 players at 2min: stayed 'filling', tier advanced to %d", tier)
}

func TestDeadline_MeetsFloor_Launches(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	// Seed 76 players (>= tier-0 floor of 75). 76/4 = 19 squads in one lobby.
	seedLobbyWithPlayers(t, m, "us-east", 1600, 76)
	lobbyID := singleFillingLobby(t, st)

	*nowp = base.Add(2*time.Minute + time.Second)
	m.ProcessDueLobbiesForTest(context.Background())

	if s := lobbyStatus(t, st, lobbyID); s != "launched" {
		t.Errorf("status=%q, want 'launched' (76>=75 at 2min should launch)", s)
	}
	var botCount int
	_ = st.PG.QueryRow(context.Background(),
		`SELECT bot_count FROM matches WHERE lobby_id=$1`, lobbyID).Scan(&botCount)
	if botCount != 0 {
		t.Errorf("bot_count=%d, want 0 (enough real players, no bots)", botCount)
	}
	t.Logf("76 players at 2min: launched with bot_count=%d", botCount)
}

func TestDeadline_HardCap_BotBackfill(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	base := time.Unix(1_700_000_000, 0)
	nowp := &base
	m.SetClockForTest(func() time.Time { return *nowp })

	// Seed 20 players (< every floor). Should ride through tier 0 (2m) and tier 1 (4m)
	// without launching, then at the 5m hard cap bot-fill to 50 and launch.
	seedLobbyWithPlayers(t, m, "us-east", 1600, 20)
	lobbyID := singleFillingLobby(t, st)

	// tier 0 @2min: below 75 -> advance
	*nowp = base.Add(2*time.Minute + time.Second)
	m.ProcessDueLobbiesForTest(context.Background())
	// tier 1 @4min: below 60 -> advance
	*nowp = base.Add(4*time.Minute + time.Second)
	m.ProcessDueLobbiesForTest(context.Background())
	// tier 2 @5min: below 50 -> bot-fill to 50 and launch
	*nowp = base.Add(5*time.Minute + time.Second)
	m.ProcessDueLobbiesForTest(context.Background())

	if s := lobbyStatus(t, st, lobbyID); s != "launched" {
		t.Fatalf("status=%q, want 'launched' at hard cap", s)
	}
	var realPlayers []string
	var botCount int
	if err := st.PG.QueryRow(context.Background(),
		`SELECT player_ids, bot_count FROM matches WHERE lobby_id=$1`, lobbyID).
		Scan(&realPlayers, &botCount); err != nil {
		t.Fatalf("read match: %v", err)
	}
	if len(realPlayers) != 20 {
		t.Errorf("real players=%d, want 20", len(realPlayers))
	}
	if botCount != 30 {
		t.Errorf("bot_count=%d, want 30 (50 floor - 20 real)", botCount)
	}
	t.Logf("20 players at hard cap: launched with %d real + %d bots = 50 (degradation VISIBLE)",
		len(realPlayers), botCount)
}

// ── helpers ──

func singleFillingLobby(t *testing.T, st *store.Store) string {
	t.Helper()
	var id string
	err := st.PG.QueryRow(context.Background(),
		`SELECT lobby_id FROM lobbies WHERE status='filling'`).Scan(&id)
	if err != nil {
		t.Fatalf("expected exactly one filling lobby: %v", err)
	}
	return id
}

func lobbyStatus(t *testing.T, st *store.Store, lobbyID string) string {
	t.Helper()
	var s string
	if err := st.PG.QueryRow(context.Background(),
		`SELECT status FROM lobbies WHERE lobby_id=$1`, lobbyID).Scan(&s); err != nil {
		t.Fatalf("read status: %v", err)
	}
	return s
}
