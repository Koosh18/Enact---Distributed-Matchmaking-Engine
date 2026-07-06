// Package matching is the atomic core of Enact (DESIGN.md §4).
//
// ─────────────────────────────────────────────────────────────────────────────
//  THIS FILE IS YOURS TO WRITE.
//
//  I (the reviewer) have scaffolded the types, signatures, constants, the
//  optimistic-retry loop shape, and the exact CONTRACT each method must satisfy.
//  The bodies of the two functions that matter — fillSquad and fillLobbyAndMaybeLaunch —
//  are left as TODO(you). Everything you write here is what an interviewer will grill.
//
//  Golden rule (DESIGN.md §4): every capacity check MUST be an ATOMIC conditional
//  write. Never `read count` then later `write count+1` — that is the 5-member bug.
//  In Redis, use a Lua script (single-threaded => runs uninterrupted). In Postgres,
//  put the condition in the WHERE clause of the UPDATE/INSERT itself.
// ─────────────────────────────────────────────────────────────────────────────
package matching

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/enact/matchmaker/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// pgxNoRows is returned by QueryRow.Scan when a conditional UPDATE ... RETURNING matched
// zero rows — our signal for "someone already launched this" (idempotent no-op).
var pgxNoRows = pgx.ErrNoRows

const (
	SquadCapacity = 4  // players per squad
	LobbyCapacity = 25 // squads per lobby (Step 1: fixed target; decaying floor comes in Step 2)
)

// ErrFull is returned by an atomic fill attempt when the target just filled up
// (i.e. this caller LOST the optimistic race). The caller retries into another target.
var ErrFull = errors.New("target is full")

type Matcher struct {
	st *store.Store
	// clock is injectable so tests can drive deadlines without waiting real minutes.
	// Defaults to time.Now; tests can set a controllable clock via SetClockForTest.
	clock func() time.Time
	// ownsLobby gates which lobbies THIS node processes in the deadline loop (§11 partitioned
	// ownership). Default owns everything (single node). Multi-node wires in the Kafka-
	// consumer-group-derived predicate. Safe either way: the launch is idempotent.
	ownsLobby func(lobbyID string) bool
}

func New(st *store.Store) *Matcher {
	return &Matcher{st: st, clock: time.Now, ownsLobby: func(string) bool { return true }}
}

// SetOwnershipFilter installs the partitioned-ownership predicate (§11). A node's deadline
// loop only processes lobbies it owns; on rebalance the survivor's predicate starts returning
// true for the dead node's lobbies, so it picks up their durable Redis deadlines.
func (m *Matcher) SetOwnershipFilter(owns func(lobbyID string) bool) { m.ownsLobby = owns }

func (m *Matcher) now() time.Time { return m.clock() }

// SetClockForTest overrides the clock (test seam only) so deadline logic can be exercised
// deterministically without real-time waits.
func (m *Matcher) SetClockForTest(f func() time.Time) { m.clock = f }

// JoinResult tells the caller/UI what happened to a join.
type JoinResult struct {
	PlayerID string
	SquadID  string
	LobbyID  string
	Launched bool // true if THIS join was the one that completed & launched the lobby
}

// Join is the single Step-1 entry point (called by POST /queue/join).
//
// Pipeline (all optimistic, DESIGN.md §4.3):
//   2. if the squad just became full, assign it to a lobby, atomically claim a slot
//      (fillLobbyAndMaybeLaunch).
//   3. if the lobby just became full, launch it idempotently (§4.4).
//
// The retry loops below handle "lost the race" (ErrFull) by trying another target.
// I've written the loop skeletons; you fill the atomic bodies they call.
func (m *Matcher) Join(ctx context.Context, playerID, region string, mmr int) (*JoinResult, error) {
	return m.join(ctx, playerID, region, mmr)
}

// join is the assign pipeline: claim a squad slot, then (if the squad filled) a lobby slot.
// Once a player is placed in a lobby they STAY there — a player is never migrated between
// lobbies (design decision: no cross-lobby migration; under-fill is tolerated per §3.3, and
// a lobby launches on its decaying-floor deadline regardless).
func (m *Matcher) join(ctx context.Context, playerID, region string, mmr int) (*JoinResult, error) {
	bucket := RankBucket(mmr)

	// ── Step 1: claim a squad slot, retrying into a different squad on loss.
	//
	// Under heavy contention, repeatedly picking a thin open-set of nearly-full squads can
	// lose the race many times in a row (retry-exhaustion — a liveness bug, not a correctness
	// one; the atomic fill never oversells). The fix: after `pickBudget` failed picks, stop
	// competing for the crowded few and CREATE a fresh squad we own → forward progress.
	var squadID string
	var squadNowFull bool
	const pickBudget = 4
	for attempt := 0; attempt < maxRetries; attempt++ {
		sid, err := m.pickOpenSquad(ctx, region, bucket, attempt >= pickBudget)
		if err != nil {
			return nil, err
		}
		full, err := m.fillSquad(ctx, sid, playerID)
		if errors.Is(err, ErrFull) {
			m.dropOpenSquad(ctx, region, bucket, sid)
			continue
		}
		if err != nil {
			return nil, err
		}
		squadID, squadNowFull = sid, full
		if full {
			m.dropOpenSquad(ctx, region, bucket, sid)
		}
		break
	}
	if squadID == "" {
		return nil, errors.New("could not claim a squad slot after retries")
	}

	// Start liveness tracking: the player now owes us heartbeats, and the reaper needs the
	// player->squad reverse lookup to clean up on disconnect (§7). Also record phase.
	if err := m.trackLiveness(ctx, playerID, squadID); err != nil {
		return nil, err
	}

	res := &JoinResult{PlayerID: playerID, SquadID: squadID}

	// A squad only becomes eligible for a lobby once it is FULL (4 players).
	if !squadNowFull {
		return res, nil
	}

	// ── Step 2: claim a lobby slot for the now-full squad, retrying on loss.
	const lobbyPickBudget = 4
	for attempt := 0; attempt < maxRetries; attempt++ {
		lid, err := m.pickOpenLobby(ctx, region, bucket, attempt >= lobbyPickBudget)
		if err != nil {
			return nil, err
		}
		launched, err := m.fillLobbyAndMaybeLaunch(ctx, lid, squadID)
		if errors.Is(err, ErrFull) {
			m.dropOpenLobby(ctx, region, bucket, lid)
			continue
		}
		if err != nil {
			return nil, err
		}
		res.LobbyID, res.Launched = lid, launched
		break
	}
	if res.LobbyID == "" {
		return nil, errors.New("could not claim a lobby slot after retries")
	}
	return res, nil
}

const maxRetries = 16

// FillSquadForTest exposes the atomic squad fill to the test package so we can prove
// its concurrency safety in isolation (before the lobby stage is implemented).
// Not part of the public API — test seam only.
func (m *Matcher) FillSquadForTest(ctx context.Context, squadID, playerID string) (bool, error) {
	return m.fillSquad(ctx, squadID, playerID)
}

// ─────────────────────────────────────────────────────────────────────────────
//  TODO(you) #1 — the heart of the project.
//
//  fillSquad atomically adds playerID to squadID IF the squad has < SquadCapacity.
//
//  CONTRACT:
//    - returns (nowFull=true, nil)  if the add succeeded AND that made the squad full.
//    - returns (nowFull=false, nil) if the add succeeded and there's still room.
//    - returns (false, ErrFull)     if the squad was already full (caller lost the race).
//    - MUST be atomic: under N concurrent callers, the squad size can NEVER exceed 4.
//
//  HOW (DESIGN.md §4.2): a Redis Lua script. Because Redis is single-threaded, the
//  whole script runs uninterrupted, so the "check < 4" and the "add" are ONE step —
//  there is no window for a second caller to sneak in. Suggested keys:
//     squad:{id}:count   (INT)     squad:{id}:members (SET, guards a player joining twice)
//
//  Think about (I WILL ask you these in review):
//    - What does the script return so you can tell full-after / room-left / already-full apart?
//    - Idempotency: if the SAME player retries, must their SADD not double-count. How?
//    - Why can this never produce a 5-member squad, in one sentence?
// ─────────────────────────────────────────────────────────────────────────────
// ── IMPLEMENTED (reference) ──
//
// The Lua script is THE lesson. Redis runs the whole script atomically (single-threaded:
// it will not interleave with any other command), so the "check < 4" and the "add" are
// ONE indivisible step. That is why a 5th member is impossible — a concurrent caller
// cannot slip between our check and our write; it runs entirely before or entirely after.
//
// Return codes (an int, so Go can tell the 4 outcomes apart):
//    2  = added, and that made the squad FULL (count == cap)
//    1  = added, room still remains        (count <  cap)
//    0  = player was ALREADY a member (idempotent no-op; e.g. a retry) — treat as success
//   -1  = squad was already FULL, player NOT added (caller lost the race -> ErrFull)
//
// KEYS[1] = squad:{id}:count      ARGV[1] = playerID
// KEYS[2] = squad:{id}:members    ARGV[2] = capacity (4)
var fillSquadScript = redis.NewScript(`
local count_key   = KEYS[1]
local members_key = KEYS[2]
local player      = ARGV[1]
local cap         = tonumber(ARGV[2])

-- IDEMPOTENCY FIRST: if the player is already in this squad (a retry), do NOT increment.
-- This makes re-processing the same join a no-op instead of a double-count.
if redis.call('SISMEMBER', members_key, player) == 1 then
    return 0
end

local count = tonumber(redis.call('GET', count_key) or '0')
if count >= cap then
    return -1            -- FULL: reject. This is the "< cap" gate (>= cap means no room).
end

-- There is room. Add the member and bump the count — atomically, within this script.
redis.call('SADD', members_key, player)
count = redis.call('INCR', count_key)

if count >= cap then
    return 2            -- now full
end
return 1               -- added, room remains
`)

// fillSquad: atomic INCR-if-<cap add of playerID into squadID. See contract above.
func (m *Matcher) fillSquad(ctx context.Context, squadID, playerID string) (nowFull bool, err error) {
	res, err := fillSquadScript.Run(ctx, m.st.Redis,
		[]string{keySquadCount(squadID), keySquadMembers(squadID)},
		playerID, SquadCapacity,
	).Int()
	if err != nil {
		return false, fmt.Errorf("fillSquad lua: %w", err)
	}
	switch res {
	case -1:
		return false, ErrFull // lost the race; caller retries into another squad
	case 2:
		return true, nil // added -> now full
	case 1, 0:
		return false, nil // added with room, OR idempotent no-op (already a member)
	default:
		return false, fmt.Errorf("fillSquad: unexpected lua return %d", res)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
//  TODO(you) #2 — the lobby fill + idempotent launch.
//
//  fillLobbyAndMaybeLaunch atomically adds squadID to lobbyID IF the lobby has
//  < LobbyCapacity squads; if that made it full, it LAUNCHES the lobby exactly once.
//
//  CONTRACT:
//    - returns (launched=true,  nil) if this call filled the lobby AND launched it.
//    - returns (launched=false, nil) if the add succeeded with room to spare.
//    - returns (false, ErrFull)      if the lobby was already full (lost the race).
//
//  HOW:
//    - the "add squad if < 25" part = same pattern as fillSquad (Redis Lua, atomic).
//    - the LAUNCH part is the idempotent conditional write (DESIGN.md §4.4). It touches
//      Postgres (durable truth), NOT just Redis. Use:
//         UPDATE lobbies SET status='launched' WHERE lobby_id=$1 AND status='filling'
//         RETURNING lobby_id;    -- zero rows => someone already launched => no-op
//      and INSERT the match row (matches.lobby_id is UNIQUE = a second guard).
//
//  Think about (review questions):
//    - Redis count says "full" but Postgres launch is the AUTHORITATIVE commit (§6.2).
//      Why is it fine if the Redis count is briefly wrong but the Postgres flip is exact?
//    - If two goroutines both see the lobby hit 25, why does only ONE actually launch?
//    - This is a dual-store action. For Step 1 we accept the simple version; note where
//      the outbox/CDC (§9) will later replace the ad-hoc "write Postgres + notify".
// ─────────────────────────────────────────────────────────────────────────────
// ── IMPLEMENTED (reference #2) ──
//
// Two phases, two stores — this is the first place the DUAL-STORE reality shows up (§6):
//
//   Phase A (Redis, atomic): add squadID to the lobby IFF squad-count < cap. Same weapon
//   as fillSquad. Returns whether this add FILLED the lobby. Idempotent on squadID (a
//   squad already in this lobby is a no-op, so a retry can't double-count).
//
//   Phase B (Postgres, authoritative + idempotent): only if Phase A said "now full", we
//   LAUNCH. The launch is `UPDATE lobbies SET status='launched' WHERE status='filling'
//   RETURNING` — the AUTHORITATIVE commit. Redis merely GATED us here (§6.2): even if the
//   Redis count were briefly wrong and two goroutines both thought "full", only the FIRST
//   UPDATE matches a row and launches; the rest match zero rows and no-op. So a stale gate
//   costs at most a wasted attempt, never a double launch.
//
// NOTE (Step 1 simplification, flagged for §9): here we write Postgres directly and read the
// roster from Redis. In Step 4 the launch becomes a single Postgres txn (state + outbox row)
// and the match event flows via CDC->Kafka; the ad-hoc "write + read Redis" is replaced then.
var addSquadToLobbyScript = redis.NewScript(`
local count_key  = KEYS[1]
local squads_key = KEYS[2]
local squad      = ARGV[1]
local cap        = tonumber(ARGV[2])

-- Idempotent: a squad already assigned to this lobby is a no-op (return current fullness).
if redis.call('SISMEMBER', squads_key, squad) == 1 then
    local c = tonumber(redis.call('GET', count_key) or '0')
    if c >= cap then return 2 else return 0 end   -- 2=already full, 0=already in, room
end

local count = tonumber(redis.call('GET', count_key) or '0')
if count >= cap then
    return -1        -- lobby full, this squad NOT added (lost the race)
end

redis.call('SADD', squads_key, squad)
count = redis.call('INCR', count_key)
if count >= cap then
    return 2         -- added -> now full
end
return 1            -- added, room remains
`)

func (m *Matcher) fillLobbyAndMaybeLaunch(ctx context.Context, lobbyID, squadID string) (launched bool, err error) {
	// ── Phase A: atomic squad-into-lobby.
	res, err := addSquadToLobbyScript.Run(ctx, m.st.Redis,
		[]string{keyLobbyCount(lobbyID), keyLobbySquads(lobbyID)},
		squadID, LobbyCapacity,
	).Int()
	if err != nil {
		return false, fmt.Errorf("addSquadToLobby lua: %w", err)
	}
	switch res {
	case -1:
		return false, ErrFull // lobby full; caller retries into another lobby
	case 1, 0:
		return false, nil // added (or already in) with room to spare
	case 2:
		// full — fall through to launch. (res==2 also covers "already full & already in",
		// which is a retry; the launch below is idempotent so re-attempting is safe.)
	default:
		return false, fmt.Errorf("addSquadToLobby: unexpected lua return %d", res)
	}

	// ── Phase B: idempotent launch (§4.4). Authoritative in Postgres.
	return m.launchLobby(ctx, lobbyID)
}

// launchLobby performs the idempotent launch: exactly one caller flips filling->launched,
// writes the match row, AND writes the match.launched OUTBOX event — all in ONE Postgres
// transaction (§9). Because the state change and the event-to-publish commit atomically,
// there is no dual write: we can't launch-but-fail-to-emit or emit-but-fail-to-launch.
// A relay later publishes the outbox row to Kafka (at-least-once; consumers idempotent).
func (m *Matcher) launchLobby(ctx context.Context, lobbyID string) (launched bool, err error) {
	// We need the roster + region BEFORE the txn (they're read from Redis, not Postgres).
	region, bucket, err := m.lobbyRegionBucket(ctx, lobbyID)
	if err != nil {
		return false, err
	}
	players, err := m.lobbyPlayers(ctx, lobbyID)
	if err != nil {
		return false, err
	}
	realPlayers, botCount := partitionBots(players)
	matchID := newUUID()

	tx, err := m.st.PG.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin launch tx: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit

	// The conditional write: only the row still in 'filling' is flipped, and only once.
	var flipped string
	err = tx.QueryRow(ctx,
		`UPDATE lobbies SET status='launched'
		 WHERE lobby_id=$1 AND status='filling'
		 RETURNING lobby_id`, lobbyID).Scan(&flipped)
	if errors.Is(err, pgxNoRows) {
		return false, nil // already launched by someone else => we are a no-op
	}
	if err != nil {
		return false, fmt.Errorf("launch update: %w", err)
	}

	// Durable match record. lobby_id UNIQUE = a second, DB-level double-launch guard.
	if _, err := tx.Exec(ctx,
		`INSERT INTO matches (match_id, lobby_id, player_ids, region, bot_count)
		 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (lobby_id) DO NOTHING`,
		matchID, lobbyID, realPlayers, region, botCount); err != nil {
		return false, fmt.Errorf("insert match: %w", err)
	}

	// THE OUTBOX EVENT — same txn as the state change. Keyed by lobby_id (aggregate_id) so
	// the relay preserves per-lobby ordering into the partitioned topic (§10.1).
	payload := fmt.Sprintf(
		`{"lobby_id":%q,"match_id":%q,"region":%q,"players":%d,"bots":%d}`,
		lobbyID, matchID, region, len(realPlayers), botCount)
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES ('lobby', $1, 'match.launched', $2::jsonb)`, lobbyID, payload); err != nil {
		return false, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit launch: %w", err)
	}
	// After the durable commit: retire the lobby from the open-set (Redis hint; safe to fail).
	m.dropOpenLobby(ctx, region, bucket, lobbyID)
	return true, nil
}

// partitionBots splits a roster into real player ids (UUIDs) and a count of bot backfills.
// Bots are labeled with a "bot-" prefix by backfillBots.
func partitionBots(roster []string) (real []string, bots int) {
	for _, id := range roster {
		if len(id) >= 4 && id[:4] == "bot-" {
			bots++
			continue
		}
		real = append(real, id)
	}
	return real, bots
}

// lobbyPlayers reads every player across every squad currently in the lobby (from Redis).
func (m *Matcher) lobbyPlayers(ctx context.Context, lobbyID string) ([]string, error) {
	squads, err := m.st.Redis.SMembers(ctx, keyLobbySquads(lobbyID)).Result()
	if err != nil {
		return nil, fmt.Errorf("read lobby squads: %w", err)
	}
	var players []string
	for _, sid := range squads {
		members, err := m.st.Redis.SMembers(ctx, keySquadMembers(sid)).Result()
		if err != nil {
			return nil, fmt.Errorf("read squad members: %w", err)
		}
		players = append(players, members...)
	}
	return players, nil
}

// lobbyRegionBucket reads the durable lobby row's region/rank_bucket.
func (m *Matcher) lobbyRegionBucket(ctx context.Context, lobbyID string) (region, bucket string, err error) {
	err = m.st.PG.QueryRow(ctx,
		`SELECT region, rank_bucket FROM lobbies WHERE lobby_id=$1`, lobbyID).Scan(&region, &bucket)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", fmt.Errorf("read lobby row: %w", err)
	}
	return region, bucket, nil
}

// ─────────────────────────────────────────────────────────────────────────────
//  Below: helpers I've LEFT AS STUBS too, because how you find/create an open
//  squad/lobby is itself a §4.3 design decision (optimistic-retry-on-loss).
//  Decision recorded in DESIGN.md: a Redis SET of open ids per region:bucket;
//  pick one, attempt the atomic fill, on ErrFull drop it from the set and retry;
//  if the set is empty, CREATE a new one (uncoordinated — cheap & self-healing).
// ─────────────────────────────────────────────────────────────────────────────

// pickOpenSquad returns the id of a squad believed to have room, creating one if the
// open-set is empty.
//
// NOTE this is a HINT, not a guarantee: SRANDMEMBER may hand back a squad that another
// goroutine fills to 4 the instant after. That's fine and intentional — the AUTHORITATIVE
// check is the atomic fillSquad (§4.3). pickOpenSquad only has to make a plausible guess;
// on a wrong guess, Join()'s loop gets ErrFull, drops the squad from the open-set, and asks
// again. Optimism: cheap guess + atomic confirm + retry the rare loser.
//
// Creation is UNCOORDINATED: two goroutines both seeing an empty open-set may each create
// a squad. Accepted — two half-empty squads is cheap and self-heals; a creation lock would
// put pessimistic contention back on the hot path (§4.3, rejected alternative).
// pickOpenSquad returns an open squad to try (random member of the open-set). forceCreate
// skips the pick and makes a fresh squad — the forward-progress guarantee after too many lost
// races on a crowded open-set (§4.3).
func (m *Matcher) pickOpenSquad(ctx context.Context, region, bucket string, forceCreate bool) (string, error) {
	if !forceCreate {
		sid, err := m.st.Redis.SRandMember(ctx, keyOpenSquads(region, bucket)).Result()
		if err != nil && err != redis.Nil {
			return "", fmt.Errorf("pickOpenSquad: %w", err)
		}
		if sid != "" {
			return sid, nil
		}
	}
	// Open-set empty (or forced): create a fresh squad and register it as open.
	newID := newUUID()
	if err := m.st.Redis.SAdd(ctx, keyOpenSquads(region, bucket), newID).Err(); err != nil {
		return "", fmt.Errorf("pickOpenSquad register: %w", err)
	}
	return newID, nil
}

// dropOpenSquad removes a squad from the open-set once it is full (or found full).
// Called by Join() on ErrFull, and should be called by fillSquad's caller when a squad
// becomes full, so future picks don't keep landing on a closed squad.
func (m *Matcher) dropOpenSquad(ctx context.Context, region, bucket, squadID string) {
	_ = m.st.Redis.SRem(ctx, keyOpenSquads(region, bucket), squadID).Err()
}

// pickOpenLobby returns the id of a lobby believed to have room, creating one if none.
//
// Creating a lobby EAGERLY writes the durable Postgres row (status='filling') so that the
// idempotent launch (§4.4) has a row to flip later. Ordering decision (defend in review):
// we create the Postgres row FIRST, then register in the Redis open-set. If the process
// dies between the two, we have a durable 'filling' lobby that no one references yet — a
// harmless orphan a reconciliation sweep can GC (a "loud", detectable state, §6.1), never a
// launched match with no record. (The reverse order could register an open lobby whose row
// doesn't exist → a squad joins → launch UPDATE finds no row → silent loss. So: PG first.)
func (m *Matcher) pickOpenLobby(ctx context.Context, region, bucket string, forceCreate bool) (string, error) {
	if !forceCreate {
		lid, err := m.st.Redis.SRandMember(ctx, keyOpenLobbies(region, bucket)).Result()
		if err != nil && err != redis.Nil {
			return "", fmt.Errorf("pickOpenLobby: %w", err)
		}
		if lid != "" {
			return lid, nil
		}
	}
	newID := newUUID()
	if _, err := m.st.PG.Exec(ctx,
		`INSERT INTO lobbies (lobby_id, region, rank_bucket, status)
		 VALUES ($1, $2, $3, 'filling')`, newID, region, bucket); err != nil {
		return "", fmt.Errorf("pickOpenLobby create row: %w", err)
	}
	if err := m.st.Redis.SAdd(ctx, keyOpenLobbies(region, bucket), newID).Err(); err != nil {
		return "", fmt.Errorf("pickOpenLobby register: %w", err)
	}
	// Arm the lobby's first decaying-floor deadline (§3.2). Durable in Redis (§11.2), so the
	// poll loop launches it on schedule even if this instance dies before it fills.
	if err := m.armLobbyDeadline(ctx, newID, m.now().Unix()); err != nil {
		return "", err
	}
	return newID, nil
}

// dropOpenLobby removes a lobby from the open-set once it is full/launched.
func (m *Matcher) dropOpenLobby(ctx context.Context, region, bucket, lobbyID string) {
	_ = m.st.Redis.SRem(ctx, keyOpenLobbies(region, bucket), lobbyID).Err()
}

// RankBucket coarsely buckets MMR so only comparable players share a queue partition.
// (Constraint-widening as players age — DESIGN.md §3.4 — is Step 2; Step 1 is fixed buckets.)
func RankBucket(mmr int) string {
	switch {
	case mmr < 1000:
		return "bronze"
	case mmr < 1500:
		return "silver"
	case mmr < 2000:
		return "gold"
	default:
		return "diamond"
	}
}

// ── Redis key helpers (DESIGN.md §8.2 key layout) ──
func keySquadCount(id string) string   { return "squad:" + id + ":count" }
func keySquadMembers(id string) string { return "squad:" + id + ":members" }
func keyLobbyCount(id string) string   { return "lobby:" + id + ":count" }
func keyLobbySquads(id string) string  { return "lobby:" + id + ":squads" }
func keyOpenSquads(region, bucket string) string {
	return "open_squads:" +
	 region + ":" + bucket
}
func keyOpenLobbies(region, bucket string) string {
	return "open_lobbies:" + region + ":" + bucket
}

// newUUID returns a random RFC-4122 v4 UUID string (no external dependency).
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
