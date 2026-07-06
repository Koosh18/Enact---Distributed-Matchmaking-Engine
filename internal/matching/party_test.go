package matching_test

// Proves the atomic PARTY seed (seedSquadWithParty):
//   1. A party of N always lands together in ONE squad, never split, never overflow.
//   2. Concurrent ad-hoc joiners topping up an UNLOCKED party of 2 never push the squad >4,
//      and the 2 party members are never displaced.
//   3. Re-submitting the SAME party (retry) is idempotent — no second squad, no double-count.
//   4. A LOCKED party is a closed squad: it is NOT registered for ad-hoc top-up.
//
//   ENACT_IT=1 go test ./internal/matching -run TestParty -v

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/enact/matchmaker/internal/matching"
)

func TestParty_UnlockedTopUp_NeverOverflows(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	// An unlocked party of 2 => a squad of 2, registered for ad-hoc top-up.
	const partyID = "11111111-0000-0000-0000-000000000001"
	friendA := "aaaaaaaa-0000-0000-0000-000000000001"
	friendB := "aaaaaaaa-0000-0000-0000-000000000002"
	p := matching.Party{
		PartyID: partyID, Members: []string{friendA, friendB},
		Region: "us-east", MMR: 1600, IsLocked: false,
	}
	if _, err := m.JoinParty(context.Background(), p); err != nil {
		t.Fatalf("join party: %v", err)
	}
	squadID := "party-" + partyID

	// 50 ad-hoc players race to top up this squad (only 2 slots remain).
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := m.FillSquadForTest(context.Background(), squadID, fmt.Sprintf("adhoc-%02d", i))
			if err != nil && err != matching.ErrFull {
				t.Errorf("fill: %v", err)
			}
		}(i)
	}
	wg.Wait()

	// Squad must be exactly 4, and BOTH friends must still be in it (never displaced).
	n, _ := st.Redis.Get(context.Background(), "squad:"+squadID+":count").Int()
	if n != 4 {
		t.Errorf("squad count=%d, want 4 — overflow or displacement", n)
	}
	for _, f := range []string{friendA, friendB} {
		is, _ := st.Redis.SIsMember(context.Background(), "squad:"+squadID+":members", f).Result()
		if !is {
			t.Errorf("party member %s was displaced from the squad — promise broken", f)
		}
	}
	t.Logf("unlocked party of 2 topped up to %d, both friends retained", n)
}

func TestParty_Idempotent_Resubmit(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	const partyID = "22222222-0000-0000-0000-000000000001"
	p := matching.Party{
		PartyID: partyID,
		Members: []string{
			"bbbbbbbb-0000-0000-0000-000000000001",
			"bbbbbbbb-0000-0000-0000-000000000002",
			"bbbbbbbb-0000-0000-0000-000000000003",
		},
		Region: "us-east", MMR: 1600, IsLocked: false,
	}
	// Submit the SAME party 20x concurrently (client double-submit / retry).
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.JoinParty(context.Background(), p); err != nil {
				t.Errorf("join party: %v", err)
			}
		}()
	}
	wg.Wait()

	squadID := "party-" + partyID
	n, _ := st.Redis.Get(context.Background(), "squad:"+squadID+":count").Int()
	if n != 3 {
		t.Errorf("count=%d after 20 resubmits of a 3-party, want 3 — idempotency broken", n)
	}
	// Exactly one party row (persistParty uses ON CONFLICT DO NOTHING).
	var rows int
	_ = st.PG.QueryRow(context.Background(),
		`SELECT count(*) FROM parties WHERE party_id=$1`, partyID).Scan(&rows)
	if rows != 1 {
		t.Errorf("parties rows=%d, want 1", rows)
	}
	t.Logf("resubmitted party 20x, squad count=%d, party rows=%d (both want-exact)", n, rows)
}

func TestParty_Locked_NotToppedUp(t *testing.T) {
	st := requireIntegration(t)
	defer st.Close()
	flushRedis(t, st)
	truncatePG(t, st)
	m := matching.New(st)

	// A locked party of 2 => closed squad, NOT registered in the open-set.
	const partyID = "33333333-0000-0000-0000-000000000001"
	p := matching.Party{
		PartyID: partyID,
		Members: []string{
			"cccccccc-0000-0000-0000-000000000001",
			"cccccccc-0000-0000-0000-000000000002",
		},
		Region: "us-east", MMR: 1600, IsLocked: true,
	}
	if _, err := m.JoinParty(context.Background(), p); err != nil {
		t.Fatalf("join party: %v", err)
	}
	// The squad must NOT be in the open-set (no ad-hoc top-up for a locked party).
	is, _ := st.Redis.SIsMember(context.Background(),
		"open_squads:us-east:gold", "party-"+partyID).Result()
	if is {
		t.Errorf("locked party's squad is in the open-set — it should be closed to top-up")
	}
	t.Logf("locked party of 2 is a closed squad, not open for top-up")
}
