package matching

// ─────────────────────────────────────────────────────────────────────────────
//  MATCH COMPLETION → RE-QUEUE (the "players cycle forever" loop).
//
//  A launched match runs for a while, then ends; its players should go back into
//  matchmaking so the population is self-sustaining. On launch we snapshot a RE-QUEUE PLAN
//  (each squad's members + region/bucket + whether it was a party and its lock state) into
//  Redis, keyed to the match, and schedule the match's completion in a Redis ZSET
//  `match_completions` at launched_at + matchDuration. A poll loop (mirrors the deadline loop)
//  atomically claims due matches and re-queues each entity exactly as it originally queued:
//  a party re-enters via JoinParty (same members + lock), a solo player via Join.
//
//  Same proven patterns: durable-enough Redis ZSET (survives a matcher restart; a new owner
//  could pick it up), atomic claim (ZRANGEBYSCORE + ZREM in one Lua so two loops never
//  double-process a match), and it reuses the existing Join / JoinParty entry points so
//  re-queue goes through the exact same atomic, idempotent path as a first-time join.
// ─────────────────────────────────────────────────────────────────────────────

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// matchDuration is how long a match "runs" before its players are re-queued. Scaled by the
// same ENACT_DECAY_SCALE knob so the demo can cycle players in seconds instead of 10 minutes.
var matchDuration = scaleDuration(10 * time.Minute)

const keyMatchCompletions = "match_completions"

func keyMatchPlan(matchID string) string { return "match:" + matchID + ":plan" }

// reQueueEntity is one thing to put back into matchmaking when a match completes: either a
// party (re-formed as it was) or a set of solo players.
type reQueueEntity struct {
	PartyID  string   `json:"party_id,omitempty"` // "" for ad-hoc/solo members
	Members  []string `json:"members"`
	Region   string   `json:"region"`
	Bucket   string   `json:"bucket"`
	IsLocked bool     `json:"is_locked"`
}

// snapshotReQueuePlan records, at launch time, how to put this match's players back. Called
// inside launchLobby AFTER the durable commit (it's a best-effort convenience: if it's lost on
// a Redis crash, the worst case is those players don't auto-re-queue — no correctness impact).
func (m *Matcher) snapshotReQueuePlan(ctx context.Context, matchID, lobbyID, region, bucket string) {
	squads, err := m.st.Redis.SMembers(ctx, keyLobbySquads(lobbyID)).Result()
	if err != nil {
		log.Printf("completion: snapshot squads for %s: %v", lobbyID, err)
		return
	}
	var plan []reQueueEntity
	for _, sid := range squads {
		members, err := m.st.Redis.SMembers(ctx, keySquadMembers(sid)).Result()
		if err != nil {
			continue
		}
		// Drop bots — they don't re-queue (§3.4). Bot squads/members carry a "bot" prefix.
		real := make([]string, 0, len(members))
		for _, p := range members {
			if len(p) >= 4 && p[:4] == "bot-" {
				continue
			}
			real = append(real, p)
		}
		if len(real) == 0 {
			continue
		}
		if partyID, ok := squadPartyID(sid); ok {
			// A party squad ("party-<id>") → re-form the whole party with its original lock.
			locked := false
			_ = m.st.PG.QueryRow(ctx, `SELECT is_locked FROM parties WHERE party_id=$1`, partyID).Scan(&locked)
			plan = append(plan, reQueueEntity{PartyID: partyID, Members: real, Region: region, Bucket: bucket, IsLocked: locked})
		} else {
			// Ad-hoc squad → its members re-queue as solo players (they were never a promise).
			for _, p := range real {
				plan = append(plan, reQueueEntity{Members: []string{p}, Region: region, Bucket: bucket})
			}
		}
	}
	blob, err := json.Marshal(plan)
	if err != nil {
		return
	}
	fireAt := m.now().Add(matchDuration).Unix()
	pipe := m.st.Redis.TxPipeline()
	pipe.Set(ctx, keyMatchPlan(matchID), blob, matchDuration+time.Hour) // TTL: plan outlives the timer, then GC's
	pipe.ZAdd(ctx, keyMatchCompletions, redis.Z{Score: float64(fireAt), Member: matchID})
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("completion: schedule %s: %v", matchID, err)
	}
}

// squadPartyID returns the party id for a party-squad ("party-<uuid>"), else ok=false.
func squadPartyID(squadID string) (string, bool) {
	const p = "party-"
	if len(squadID) > len(p) && squadID[:len(p)] == p {
		return squadID[len(p):], true
	}
	return "", false
}

var claimDueMatchScript = redis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #due == 0 then return '' end
redis.call('ZREM', KEYS[1], due[1])
return due[1]
`)

// RunCompletionLoop polls for matches whose duration has elapsed and re-queues their players.
// Blocks until ctx is cancelled. Call once per matcher instance.
func (m *Matcher) RunCompletionLoop(ctx context.Context) {
	t := time.NewTicker(1 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.processCompletedMatches(ctx)
		}
	}
}

// ProcessCompletedMatchesForTest triggers one pass (test seam, drive with the injected clock).
func (m *Matcher) ProcessCompletedMatchesForTest(ctx context.Context) { m.processCompletedMatches(ctx) }

func (m *Matcher) processCompletedMatches(ctx context.Context) {
	nowUnix := m.now().Unix()
	for {
		matchID, err := claimDueMatchScript.Run(ctx, m.st.Redis, []string{keyMatchCompletions}, nowUnix).Text()
		if err != nil {
			log.Printf("completion: claim: %v", err)
			return
		}
		if matchID == "" {
			return
		}
		if err := m.completeMatch(ctx, matchID); err != nil {
			log.Printf("completion: complete %s: %v", matchID, err)
		}
	}
}

// completeMatch marks the match completed (idempotent) and re-queues its players/parties.
func (m *Matcher) completeMatch(ctx context.Context, matchID string) error {
	// Idempotent status flip: only the first completer transitions active->completed. If it's
	// already completed (a redelivery / double-claim), we no-op and don't re-queue twice.
	var flipped string
	err := m.st.PG.QueryRow(ctx,
		`UPDATE matches SET status='completed'
		 WHERE match_id=$1 AND status='active'
		 RETURNING match_id`, matchID).Scan(&flipped)
	if err == redis.Nil || err == pgxNoRows {
		return nil // already completed, or no such match → nothing to do
	}
	if err != nil {
		return fmt.Errorf("mark completed: %w", err)
	}

	blob, err := m.st.Redis.Get(ctx, keyMatchPlan(matchID)).Result()
	if err == redis.Nil {
		return nil // plan gone (Redis restarted) → players just don't auto-re-queue; acceptable
	}
	if err != nil {
		return fmt.Errorf("read plan: %w", err)
	}
	var plan []reQueueEntity
	if err := json.Unmarshal([]byte(blob), &plan); err != nil {
		return fmt.Errorf("unmarshal plan: %w", err)
	}

	for _, e := range plan {
		mmr := bucketRepresentativeMMR(e.Bucket)
		if e.PartyID != "" {
			// Re-form the party exactly as it was (same members + lock). New party id per
			// cycle would be fine, but reusing the id keeps JoinParty idempotent on retry.
			_, _ = m.JoinParty(ctx, Party{
				PartyID: e.PartyID, Members: e.Members, Region: e.Region, MMR: mmr, IsLocked: e.IsLocked,
			})
		} else {
			for _, p := range e.Members {
				_, _ = m.Join(ctx, p, e.Region, mmr)
			}
		}
	}
	_ = m.st.Redis.Del(ctx, keyMatchPlan(matchID)).Err()
	return nil
}

// bucketRepresentativeMMR maps a bucket back to an MMR that RankBucket() classifies into it,
// so a re-queued player lands in the same bucket they came from.
func bucketRepresentativeMMR(bucket string) int {
	switch bucket {
	case "bronze":
		return 500
	case "silver":
		return 1200
	case "gold":
		return 1600
	case "diamond":
		return 2400
	default:
		return 1600
	}
}
