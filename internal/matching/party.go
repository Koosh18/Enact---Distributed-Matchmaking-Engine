package matching

// Party path (DESIGN.md §2): pre-made parties queue together as one atomic squad.
// Locked parties are closed squads; unlocked parties stay open for ad-hoc top-up.

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Party is the input to JoinParty (from POST /party).
type Party struct {
	PartyID  string
	Members  []string // 1..4 player ids
	Region   string
	MMR      int
	IsLocked bool
}

// JoinParty places a whole party into matchmaking as ONE atomic squad seed, then
// (if the squad is now full / or the party is locked) assigns the squad to a lobby.
//
// KEY CONCURRENCY POINT (why this isn't just "call fillSquad N times"):
//   Calling fillSquad four times is FOUR separate atomic ops. Between them, an ad-hoc
//   joiner (or another party) could interleave and the squad could overflow, OR the
//   party could get SPLIT if one of the four INCRs loses a race. Neither is acceptable —
//   the party must land in ONE squad, all-or-nothing. So seeding is a SINGLE atomic
//   op: "add all N members IFF count + N <= 4" (or a fresh squad, count starts at 0).
func (m *Matcher) JoinParty(ctx context.Context, p Party) (*JoinResult, error) {
	if len(p.Members) < 1 || len(p.Members) > 4 {
		return nil, fmt.Errorf("party size must be 1..4, got %d", len(p.Members))
	}
	bucket := RankBucket(p.MMR)

	// 1. Persist the party as a durable promise BEFORE placing it (DESIGN.md §2, §6.1:
	//    membership is durable even though queue position is disposable). Scaffolded for you.
	if err := m.persistParty(ctx, p); err != nil {
		return nil, err
	}

	// 2. Seed a squad with the whole party, atomically.
	//    - locked party: a fresh CLOSED squad of exactly N (never topped up).
	//    - unlocked, N<4: a fresh squad of N that stays in the open-set for ad-hoc top-up.
	//    - N==4 (locked or not): a full squad => straight to lobby.
	squadID, squadFull, err := m.seedSquadWithParty(ctx, p, bucket)
	if err != nil {
		return nil, err
	}

	res := &JoinResult{PlayerID: fmt.Sprintf("party:%s", p.PartyID), SquadID: squadID}

	// A squad goes to a lobby when it is FULL, or when it is a LOCKED party (which is
	// "done" at N and will never be topped up — so it's lobby-eligible immediately).
	lobbyEligible := squadFull || p.IsLocked
	if !lobbyEligible {
		return res, nil // unlocked, not yet full: waits in the open-set for ad-hoc fills
	}

	// 3. Assign the squad to a lobby (identical retry wiring as Join()).
	const lobbyPickBudget = 4
	for attempt := 0; attempt < maxRetries; attempt++ {
		lid, err := m.pickOpenLobby(ctx, p.Region, bucket, attempt >= lobbyPickBudget)
		if err != nil {
			return nil, err
		}
		launched, err := m.fillLobbyAndMaybeLaunch(ctx, lid, squadID)
		if errors.Is(err, ErrFull) {
			m.dropOpenLobby(ctx, p.Region, bucket, lid)
			continue
		}
		if err != nil {
			return nil, err
		}
		res.LobbyID, res.Launched = lid, launched
		break
	}
	if res.LobbyID == "" {
		return nil, errors.New("could not claim a lobby slot for party after retries")
	}
	return res, nil
}

// persistParty writes the durable party record (plumbing — written for you).
func (m *Matcher) persistParty(ctx context.Context, p Party) error {
	_, err := m.st.PG.Exec(ctx,
		`INSERT INTO parties (party_id, member_ids, region, mmr, is_locked)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (party_id) DO NOTHING`, // idempotent: re-submitting the same party is a no-op
		p.PartyID, p.Members, p.Region, p.MMR, p.IsLocked)
	if err != nil {
		return fmt.Errorf("persist party: %w", err)
	}
	return nil
}

// seedSquadWithParty atomically adds all party members to a fresh squad (party-{id}).
// One atomic op — parties never split or overflow. See seedPartyScript below.
// WHY ONE ATOMIC "ADD ALL N", NOT N CALLS TO fillSquad:
//   N separate atomic INCRs are individually safe but NOT jointly atomic. Between member #2
//   and #3, an ad-hoc joiner could slip in (overflow past 4), or member #3's INCR could lose
//   a race and land the party member in a DIFFERENT squad (split the party). The party is a
//   promise: all N or nothing, in ONE squad. So seeding must be a SINGLE atomic op that adds
//   all N iff count+N <= cap. Same weapon as §4, just a wider condition.
//
// IDEMPOTENCY BY CONSTRUCTION: the squad id is DERIVED from the party id (squad "party-<id>"),
// so a retried JoinParty targets the SAME squad key; SADD of already-present members is a
// no-op and we recompute count from the set (never double-add). No extra marker key needed.
//
// The Lua sets count = SCARD(members) after adding, so it is self-correcting on retry.
//
// KEYS[1]=squad count  KEYS[2]=squad members  KEYS[3]=open-set (or "" to skip registration)
// ARGV[1]=cap  ARGV[2]=squadID (for the open-set)  ARGV[3..]=member ids
var seedPartyScript = redis.NewScript(`
local count_key   = KEYS[1]
local members_key = KEYS[2]
local open_key    = KEYS[3]
local cap         = tonumber(ARGV[1])
local squad_id    = ARGV[2]

-- Add all members (idempotent: SADD ignores duplicates), then derive count from the set.
for i = 3, #ARGV do
    redis.call('SADD', members_key, ARGV[i])
end
local count = redis.call('SCARD', members_key)

-- Guard: a fresh party squad can never exceed cap because a party is <=4 and this squad is
-- exclusively the party's (derived key). But we assert it defensively.
if count > cap then
    return -1
end

-- Register in the open-set only when asked (unlocked party with room). open_key=="" => skip.
if open_key ~= '' and count < cap then
    redis.call('SADD', open_key, squad_id)
end

redis.call('SET', count_key, count)
if count >= cap then return 2 end   -- full
return 1                            -- room remains
`)

func (m *Matcher) seedSquadWithParty(ctx context.Context, p Party, bucket string) (squadID string, full bool, err error) {
	// Deterministic squad id from the party id => retries are idempotent (same target).
	squadID = "party-" + p.PartyID

	// Register in the open-set only for an UNLOCKED party that isn't already full (so ad-hoc
	// players may top it up). A LOCKED party (or a full party) is a closed squad => open_key "".
	openKey := ""
	if !p.IsLocked && len(p.Members) < SquadCapacity {
		openKey = keyOpenSquads(p.Region, bucket)
	}

	argv := make([]any, 0, 2+len(p.Members))
	argv = append(argv, SquadCapacity, squadID)
	for _, mem := range p.Members {
		argv = append(argv, mem)
	}

	res, err := seedPartyScript.Run(ctx, m.st.Redis,
		[]string{keySquadCount(squadID), keySquadMembers(squadID), openKey},
		argv...,
	).Int()
	if err != nil {
		return "", false, fmt.Errorf("seedParty lua: %w", err)
	}
	switch res {
	case 2:
		return squadID, true, nil
	case 1:
		return squadID, false, nil
	default:
		return "", false, fmt.Errorf("seedParty: unexpected lua return %d", res)
	}
}
