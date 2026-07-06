package matching

// ─────────────────────────────────────────────────────────────────────────────
//  HEARTBEATS / LIVENESS (DESIGN.md §7, §1.1).
//
//  Postgres/Redis have no idea a player closed their tab — the "disconnect invisibility"
//  problem (§1.1). So the client must keep proving it's alive: a periodic HEARTBEAT. Miss
//  it long enough and the player is declared disconnected and removed from their squad. If
//  their squad was already in a lobby, the lobby simply carries on under-full (§3.3) — there
//  is no cross-lobby migration; a placed player stays put.
//
//  LEASE-BASED failure detection: each active player has a death-DEADLINE in the Redis
//  sorted set `player_deadlines` (score = when this player is considered dead). Every
//  heartbeat pushes that deadline forward by the timeout. A REAPER loop (mirrors the lobby
//  deadline loop) claims players whose deadline has passed and cleans them up.
//
//  §7 rules honored:
//    - interval != timeout: beat every hbInterval, declared dead after hbTimeout
//      (a multiple), so ONE dropped packet is not fatal.
//    - the SERVER clock (m.now) decides "elapsed", never the client's.
// ─────────────────────────────────────────────────────────────────────────────


import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	hbInterval = 10 * time.Second // client should beat this often
	hbTimeout  = 30 * time.Second // declared dead after this much silence (=3 missed beats)
)

const keyPlayerDeadlines = "player_deadlines"

func keyPlayerSquad(playerID string) string { return "player:" + playerID + ":squad" }

// Heartbeat records that a player is alive: pushes their death-deadline to now+hbTimeout.
// Idempotent and cheap (one ZADD). Called by POST /heartbeat. If the player isn't tracked
// yet (first heartbeat), this simply starts tracking them.
func (m *Matcher) Heartbeat(ctx context.Context, playerID string) error {
	deadline := m.now().Add(hbTimeout).Unix()
	if err := m.st.Redis.ZAdd(ctx, keyPlayerDeadlines,
		redis.Z{Score: float64(deadline), Member: playerID}).Err(); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	return nil
}

// trackLiveness starts (or refreshes) liveness tracking for a player and records which squad
// they're in, so the reaper can clean up the right squad on disconnect. Called from the join
// path once a player is placed in a squad.
func (m *Matcher) trackLiveness(ctx context.Context, playerID, squadID string) error {
	deadline := m.now().Add(hbTimeout).Unix()
	pipe := m.st.Redis.TxPipeline()
	pipe.ZAdd(ctx, keyPlayerDeadlines, redis.Z{Score: float64(deadline), Member: playerID})
	pipe.Set(ctx, keyPlayerSquad(playerID), squadID, 0)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("track liveness: %w", err)
	}
	return nil
}

// claimDeadPlayerScript atomically pops ONE player whose death-deadline has passed, so two
// reapers never clean up the same player. (Same atomic-claim pattern as the lobby deadline.)
var claimDeadPlayerScript = redis.NewScript(`
local dead = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #dead == 0 then return '' end
redis.call('ZREM', KEYS[1], dead[1])
return dead[1]
`)

// RunReaperLoop polls for players whose heartbeat lapsed and cleans each one up. Blocks until
// ctx is cancelled. Call once per matcher instance (goroutine).
func (m *Matcher) RunReaperLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.reapDeadPlayers(ctx)
		}
	}
}

// ReapDeadPlayersForTest triggers one reaper pass (test seam, drive with the injected clock).
func (m *Matcher) ReapDeadPlayersForTest(ctx context.Context) { m.reapDeadPlayers(ctx) }

// ForceDisconnect immediately runs the disconnect cleanup for a player (rather than waiting
// for the heartbeat to lapse + the reaper). Used by the interactive demo's "kill this player"
// so the effect is instant. Also removes them from the liveness set so the reaper won't
// double-process. Same code path as a reaped disconnect — just triggered now.
func (m *Matcher) ForceDisconnect(ctx context.Context, playerID string) error {
	_ = m.st.Redis.ZRem(ctx, keyPlayerDeadlines, playerID).Err()
	return m.handleDisconnect(ctx, playerID)
}

func (m *Matcher) reapDeadPlayers(ctx context.Context) {
	nowUnix := m.now().Unix()
	for {
		playerID, err := claimDeadPlayerScript.Run(ctx, m.st.Redis,
			[]string{keyPlayerDeadlines}, nowUnix).Text()
		if err != nil {
			log.Printf("reaper: claim: %v", err)
			return
		}
		if playerID == "" {
			return
		}
		if err := m.handleDisconnect(ctx, playerID); err != nil {
			log.Printf("reaper: disconnect %s: %v", playerID, err)
		}
	}
}

// handleDisconnect removes a dead player from their squad and marks them disconnected in
// Postgres. Removing a squad member changes that squad's (and its lobby's) player count —
// which the decaying-floor timer already accounts for at launch time.
//
// That is the WHOLE story: there is no cross-lobby migration. If the squad was already in a
// lobby, the lobby just carries on with one fewer player (under-fill is tolerated, §3.3) and
// launches on its decaying-floor deadline. A placed player is never moved to another lobby.
func (m *Matcher) handleDisconnect(ctx context.Context, playerID string) error {
	// Which squad were they in?
	squadID, err := m.st.Redis.Get(ctx, keyPlayerSquad(playerID)).Result()
	if err == redis.Nil {
		squadID = "" // not in a squad (e.g. still queuing) — just mark disconnected
	} else if err != nil {
		return fmt.Errorf("read player squad: %w", err)
	}

	if squadID != "" {
		if err := m.removeFromSquad(ctx, squadID, playerID); err != nil {
			return err
		}
	}

	// Authoritative durable fact: mark the player disconnected (Postgres = truth, §6.1).
	// We write phase FIRST (the important fact), Redis cleanup is a derived hint (§ "write
	// the authoritative fact first" — a failed Redis dec self-heals via recount).
	if _, err := m.st.PG.Exec(ctx,
		`UPDATE players SET phase='team_building', current_lobby_id=NULL, updated_at=now()
		 WHERE player_id=$1`, playerID); err != nil {
		// players row may not exist in Step-1 join path (we don't persist players yet on
		// solo join); tolerate that for now — the Redis cleanup above is the meaningful part.
		return fmt.Errorf("mark disconnected: %w", err)
	}
	// Clean up the reverse-lookup key.
	_ = m.st.Redis.Del(ctx, keyPlayerSquad(playerID)).Err()
	return nil
}

// removeMemberScript atomically removes a member from a set and decrements its count key,
// but ONLY if it was actually present (so a double-remove can't drive the count negative).
// Idempotent. Generic over (members-set, count-key): used for both squad membership (a
// player leaving a squad) and lobby membership (a squad leaving a lobby, in the saga).
var removeMemberScript = redis.NewScript(`
local members_key = KEYS[1]
local count_key   = KEYS[2]
local member      = ARGV[1]
if redis.call('SREM', members_key, member) == 0 then
    return 0            -- was not present; nothing to do (idempotent)
end
local c = redis.call('DECR', count_key)
if c < 0 then           -- defensive: never let the count go negative
    redis.call('SET', count_key, 0)
    return 0
end
return 1
`)

func (m *Matcher) removeFromSquad(ctx context.Context, squadID, playerID string) error {
	err := removeMemberScript.Run(ctx, m.st.Redis,
		[]string{keySquadMembers(squadID), keySquadCount(squadID)},
		playerID,
	).Err()
	if err != nil {
		return fmt.Errorf("removeFromSquad: %w", err)
	}
	return nil
}
