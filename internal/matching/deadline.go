package matching

// ─────────────────────────────────────────────────────────────────────────────
//  DEADLINES & THE DECAYING FLOOR (DESIGN.md §3.2, §11.2).
//
//  A lobby must launch on a schedule, not just when 25 squads happen to arrive. Each
//  lobby carries a DEADLINE; when it fires we evaluate the lobby against a floor that
//  RELAXES with the lobby's age (decaying floor): easier to launch the longer it waits,
//  so every lobby eventually launches — bounding how long any player waits for a game.
//
//  WHERE THE TIMER LIVES (the important §11.2 decision): NOT in matcher memory
//  (time.AfterFunc would die with the process and orphan the lobby). It lives in a Redis
//  SORTED SET `lobby_deadlines` (score = fire-at unix seconds). Any instance can poll it,
//  so a crashed poller's lobbies are picked up by another (Step 4 makes ownership explicit).
//
//  THE POLL LOOP claims each due lobby ATOMICALLY (ZREM-in-Lua) so that when >1 poller
//  runs (Step 4), exactly one processes a given due lobby — no double-fire. Idempotent
//  launch (§4.4) is the backstop even if that guarantee ever slips.
// ─────────────────────────────────────────────────────────────────────────────

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// decayTier is one step of the decaying floor: once a lobby is `AtAge` old, it may launch
// with >= Floor players. UseBots means "at this (final) tier, backfill with bots to Floor
// and force-launch" (DESIGN.md §3.5 — bots are a labeled last resort, not a metric hack).
type decayTier struct {
	AtAge time.Duration
	Floor int
	UseBots bool
}

// The schedule (DESIGN.md §3.2). PLAYERS, not squads: a lobby holds up to 100 players.
// Floors are fixed; the tier AGES are scaled by ENACT_DECAY_SCALE (default 1.0 = prod 2/4/5
// min). Set e.g. ENACT_DECAY_SCALE=0.025 for a demo (→ 3s/6s/7.5s) to watch timeouts fire fast.
var decaySchedule = buildDecaySchedule()

func buildDecaySchedule() []decayTier {
	return []decayTier{
		{AtAge: scaleDuration(2 * time.Minute), Floor: 75, UseBots: false},
		{AtAge: scaleDuration(4 * time.Minute), Floor: 60, UseBots: false},
		{AtAge: scaleDuration(5 * time.Minute), Floor: 50, UseBots: true}, // hard cap: bot-fill to 50, launch
	}
}

// scaleDuration multiplies a wall-clock duration by ENACT_DECAY_SCALE (default 1.0 = prod).
// Used for both the lobby decay tiers and the match duration, so a demo can dial the whole
// system's timescale down with one knob (e.g. 0.05 → 6s/12s/15s tiers, 30s match).
func scaleDuration(d time.Duration) time.Duration {
	scale := 1.0
	if v := os.Getenv("ENACT_DECAY_SCALE"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			scale = f
		}
	}
	return time.Duration(float64(d) * scale)
}

const keyLobbyDeadlines = "lobby_deadlines"

// KeyLobbyDeadlines is the exported name of the deadline ZSET (the read model reads scores
// from it to show a live per-lobby countdown).
const KeyLobbyDeadlines = keyLobbyDeadlines

// TierFloor returns the player floor for a given decay tier (clamped to the last tier).
// Exposed so the dashboard can show "needs N to launch" alongside the countdown.
func TierFloor(tier int) int {
	if tier < 0 {
		tier = 0
	}
	if tier >= len(decaySchedule) {
		tier = len(decaySchedule) - 1
	}
	return decaySchedule[tier].Floor
}

func keyLobbyMeta(id string) string { return "lobby:" + id + ":meta" } // hash: created_at, tier

// armLobbyDeadline registers a lobby's FIRST deadline when it is created. Stores creation
// time + tier=0 in a meta hash, and ZADDs the fire-at (created + tier0.AtAge) to the sorted set.
func (m *Matcher) armLobbyDeadline(ctx context.Context, lobbyID string, nowUnix int64) error {
	fireAt := nowUnix + int64(decaySchedule[0].AtAge.Seconds())
	pipe := m.st.Redis.TxPipeline()
	pipe.HSet(ctx, keyLobbyMeta(lobbyID), "created_at", nowUnix, "tier", 0)
	pipe.ZAdd(ctx, keyLobbyDeadlines, redis.Z{Score: float64(fireAt), Member: lobbyID})
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("arm deadline: %w", err)
	}
	return nil
}

// claimDueLobbyScript atomically pops ONE due lobby (score <= now) off the sorted set.
// ZRANGEBYSCORE to find the earliest due, then ZREM it — in one script so two pollers can
// never claim the same lobby. Returns the lobby id, or empty string if none is due.
var claimDueLobbyScript = redis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #due == 0 then
    return ''
end
redis.call('ZREM', KEYS[1], due[1])
return due[1]
`)

// RunDeadlineLoop polls for due lobbies every second and processes each. Blocks until ctx
// is cancelled. Call once per matcher instance (as a goroutine).
func (m *Matcher) RunDeadlineLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.processDueLobbies(ctx)
		}
	}
}

// ProcessDueLobbiesForTest triggers one pass of due-lobby processing (test seam, so tests
// can advance the injected clock and then deterministically fire deadlines without waiting).
func (m *Matcher) ProcessDueLobbiesForTest(ctx context.Context) { m.processDueLobbies(ctx) }

// processDueLobbies claims and handles every lobby that is due right now.
func (m *Matcher) processDueLobbies(ctx context.Context) {
	nowUnix := m.now().Unix()
	for {
		lobbyID, err := claimDueLobbyScript.Run(ctx, m.st.Redis,
			[]string{keyLobbyDeadlines}, nowUnix).Text()
		if err != nil {
			log.Printf("deadline: claim: %v", err)
			return
		}
		if lobbyID == "" {
			return // nothing else due
		}
		if err := m.handleDueLobby(ctx, lobbyID); err != nil {
			log.Printf("deadline: handle %s: %v", lobbyID, err)
			// On error we do NOT re-arm here; a reconciliation sweep (Step 2b) would catch a
			// dropped deadline. For now, log it — losing a deadline is a liveness issue, and
			// the launch itself remains idempotent so no correctness is at risk.
		}
	}
}

// handleDueLobby evaluates one due lobby against its current decay tier.
//   - if the lobby already launched (someone filled it to 25 squads first), we're done.
//   - if player count >= this tier's floor  => launch (idempotent).
//   - if this tier uses bots (final tier)   => bot-fill to floor, then launch.
//   - otherwise                             => advance to the next tier and re-arm the deadline.
func (m *Matcher) handleDueLobby(ctx context.Context, lobbyID string) error {
	// PARTITIONED OWNERSHIP (§11): only the node that owns this lobby's partition processes it.
	// If we claimed it but don't own it (e.g. a not-yet-owning node raced the claim), put the
	// deadline back so the OWNER handles it — we never process another node's lobby, and we
	// never lose the deadline. (Belt; the idempotent launch is the suspenders.)
	if !m.ownsLobby(lobbyID) {
		m.st.Redis.ZAdd(ctx, keyLobbyDeadlines, redis.Z{Score: float64(m.now().Unix()), Member: lobbyID})
		return nil
	}

	// If it's no longer 'filling' in Postgres, it already launched/compensated — nothing to do.
	var status string
	if err := m.st.PG.QueryRow(ctx,
		`SELECT status FROM lobbies WHERE lobby_id=$1`, lobbyID).Scan(&status); err != nil {
		if err == pgxNoRows {
			return nil // lobby row gone; treat as done
		}
		return fmt.Errorf("read status: %w", err)
	}
	if status != "filling" {
		return nil
	}

	tier, createdAt, err := m.lobbyTier(ctx, lobbyID)
	if err != nil {
		return err
	}
	playerCount, err := m.lobbyPlayerCount(ctx, lobbyID)
	if err != nil {
		return err
	}
	t := decaySchedule[tier]

	// Meets this tier's floor => launch now.
	if playerCount >= t.Floor {
		_, err := m.launchLobby(ctx, lobbyID)
		return err
	}

	// Final tier with bots => backfill to floor and force-launch (labeled, §3.5).
	if t.UseBots {
		botsNeeded := t.Floor - playerCount
		if err := m.backfillBots(ctx, lobbyID, botsNeeded); err != nil {
			return err
		}
		_, err := m.launchLobby(ctx, lobbyID)
		return err
	}

	// Below floor, not final tier => advance a tier and re-arm at the next deadline.
	nextTier := tier + 1
	nextFireAt := createdAt + int64(decaySchedule[nextTier].AtAge.Seconds())
	pipe := m.st.Redis.TxPipeline()
	pipe.HSet(ctx, keyLobbyMeta(lobbyID), "tier", nextTier)
	pipe.ZAdd(ctx, keyLobbyDeadlines, redis.Z{Score: float64(nextFireAt), Member: lobbyID})
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("re-arm next tier: %w", err)
	}
	return nil
}

// lobbyTier reads the current decay tier index and creation time from the meta hash.
func (m *Matcher) lobbyTier(ctx context.Context, lobbyID string) (tier int, createdAt int64, err error) {
	vals, err := m.st.Redis.HMGet(ctx, keyLobbyMeta(lobbyID), "tier", "created_at").Result()
	if err != nil {
		return 0, 0, fmt.Errorf("read meta: %w", err)
	}
	tier = atoiDefault(vals[0], 0)
	createdAt = int64(atoiDefault(vals[1], 0))
	return tier, createdAt, nil
}

// lobbyPlayerCount = sum of member counts across all squads currently in the lobby.
func (m *Matcher) lobbyPlayerCount(ctx context.Context, lobbyID string) (int, error) {
	squads, err := m.st.Redis.SMembers(ctx, keyLobbySquads(lobbyID)).Result()
	if err != nil {
		return 0, fmt.Errorf("read lobby squads: %w", err)
	}
	total := 0
	for _, sid := range squads {
		n, err := m.st.Redis.SCard(ctx, keySquadMembers(sid)).Result()
		if err != nil {
			return 0, fmt.Errorf("scard squad: %w", err)
		}
		total += int(n)
	}
	return total, nil
}

// backfillBots adds N bot players to a synthetic bot-squad in the lobby so the match can
// launch. Bots are LABELED: matches.bot_count records how many, so degradation is visible
// (DESIGN.md §3.5 — bots are a labeled last resort, never a way to silently look full).
func (m *Matcher) backfillBots(ctx context.Context, lobbyID string, n int) error {
	if n <= 0 {
		return nil
	}
	botSquad := "bots-" + lobbyID
	members := make([]any, 0, n)
	for i := 0; i < n; i++ {
		members = append(members, fmt.Sprintf("bot-%s-%d", lobbyID, i))
	}
	pipe := m.st.Redis.TxPipeline()
	pipe.SAdd(ctx, keySquadMembers(botSquad), members...)
	pipe.SAdd(ctx, keyLobbySquads(lobbyID), botSquad)
	pipe.HSet(ctx, keyLobbyMeta(lobbyID), "bot_count", n)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("backfill bots: %w", err)
	}
	return nil
}

func atoiDefault(v any, def int) int {
	s, ok := v.(string)
	if !ok {
		return def
	}
	var n int
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return def
	}
	return n
}
