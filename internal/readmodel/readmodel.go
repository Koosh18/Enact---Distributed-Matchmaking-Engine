// Package readmodel builds the live dashboard snapshot (DESIGN.md §8.4 — CQRS read side).
//
// WHY THIS EXISTS SEPARATELY: dashboard/analytics reads must NOT contend with the write-side
// correctness hot path (the matcher's atomic fills). So a background poller computes a
// snapshot on an interval into an in-memory cache; the HTTP/WS handlers serve the CACHED
// snapshot. Reads are therefore eventually-consistent and fully decoupled from writes —
// exactly the CQRS property (§8.4). A slightly-stale dashboard is fine; humans read the view,
// the matcher reads authoritative state.
//
// STEP-3 vs STEP-4: today the poller aggregates by scanning Redis + counting Postgres. In
// Step 4 the FEEDER is swapped for a Kafka consumer maintaining the snapshot from the
// match-lifecycle event log — same served snapshot, event-fed instead of polled. The seam is
// Builder.compute(); everything downstream (cache, handlers, UI) is unchanged.
package readmodel

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/store"
)

// Snapshot is the whole dashboard state at one instant — now a FULL HIERARCHY so the UI can
// drill lobbies -> squads -> players and act on any level.
type Snapshot struct {
	AtUnix          int64          `json:"at_unix"`
	QueueByBucket   map[string]int `json:"queue_by_bucket"`
	Lobbies         []LobbyView    `json:"lobbies"`          // filling lobbies, each with its squads+players
	WaitingSquads   []SquadView    `json:"waiting_squads"`   // open (not-yet-in-lobby) squads
	RecentMatches   []MatchView    `json:"recent_matches"`   // last launched matches
	MatchesLaunched int            `json:"matches_launched"`
	DoubleBooks     int            `json:"double_books"`
	TotalPlayers    int            `json:"total_players"`
	BotFillPct      float64        `json:"bot_fill_pct"`     // matches that needed >=1 bot / total
	BotMatches      int            `json:"bot_matches"`      // # matches that needed >=1 bot
	TotalBots       int            `json:"total_bots"`       // total bots injected across all matches
	TotalMatchSeats int            `json:"total_match_seats"` // total player+bot seats across matches
	SquadsForming   int            `json:"squads_forming"`
}

type LobbyView struct {
	LobbyID      string      `json:"lobby_id"`
	Region       string      `json:"region"`
	Bucket       string      `json:"bucket"`
	Players      int         `json:"players"`
	Squads       []SquadView `json:"squads"`
	Tier         int         `json:"tier"`
	DeadlineUnix int64       `json:"deadline_unix"` // when this lobby's current tier fires (from the ZSET)
	Floor        int         `json:"floor"`         // players needed to launch at the current tier
}

type SquadView struct {
	SquadID string   `json:"squad_id"`
	Region  string   `json:"region"`
	Bucket  string   `json:"bucket"`
	Members []string `json:"members"`
	IsParty bool     `json:"is_party"`
	IsBots  bool     `json:"is_bots"`
}

type MatchView struct {
	LobbyID    string `json:"lobby_id"`
	Region     string `json:"region"`
	Players    int    `json:"players"`
	Bots       int    `json:"bots"`
	LaunchedAt int64  `json:"launched_at"`
}

type Builder struct {
	st   *store.Store
	mu   sync.RWMutex
	last Snapshot
}

func New(st *store.Store) *Builder {
	return &Builder{st: st, last: Snapshot{QueueByBucket: map[string]int{}}}
}

func (b *Builder) Latest() Snapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.last
}

func (b *Builder) Run(ctx context.Context, interval time.Duration) {
	if s, err := b.compute(ctx); err == nil {
		b.store(s)
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if s, err := b.compute(ctx); err == nil {
				b.store(s)
			}
		}
	}
}

func (b *Builder) store(s Snapshot) {
	b.mu.Lock()
	b.last = s
	b.mu.Unlock()
}

// squadView loads one squad's members + classifies it (party / bots / ad-hoc).
func (b *Builder) squadView(ctx context.Context, squadID, region, bucket string) SquadView {
	members, _ := b.st.Redis.SMembers(ctx, "squad:"+squadID+":members").Result()
	sort.Strings(members)
	return SquadView{
		SquadID: squadID, Region: region, Bucket: bucket, Members: members,
		IsParty: len(squadID) > 6 && squadID[:6] == "party-",
		IsBots:  len(squadID) > 5 && squadID[:5] == "bots-",
	}
}

func (b *Builder) compute(ctx context.Context) (Snapshot, error) {
	s := Snapshot{AtUnix: time.Now().Unix(), QueueByBucket: map[string]int{}}

	// Matches launched + bot metrics (Postgres = durable truth) + recent list. We expose raw
	// COUNTS (bot_matches, total_bots) alongside the %, because a % alone is misleading —
	// "100% bot-filled" reads as catastrophic when it's really one tiny demo lobby (§3.5:
	// degradation must be legible, not laundered into a single ratio).
	_ = b.st.PG.QueryRow(ctx, `SELECT count(*) FROM matches`).Scan(&s.MatchesLaunched)
	_ = b.st.PG.QueryRow(ctx, `SELECT count(*) FROM matches WHERE bot_count > 0`).Scan(&s.BotMatches)
	_ = b.st.PG.QueryRow(ctx, `SELECT COALESCE(sum(bot_count),0) FROM matches`).Scan(&s.TotalBots)
	_ = b.st.PG.QueryRow(ctx,
		`SELECT COALESCE(sum(cardinality(player_ids) + bot_count),0) FROM matches`).Scan(&s.TotalMatchSeats)
	if s.MatchesLaunched > 0 {
		s.BotFillPct = 100 * float64(s.BotMatches) / float64(s.MatchesLaunched)
	}
	if mrows, err := b.st.PG.Query(ctx,
		`SELECT lobby_id, region, cardinality(player_ids), bot_count, extract(epoch from launched_at)::bigint
		 FROM matches ORDER BY launched_at DESC LIMIT 30`); err == nil {
		for mrows.Next() {
			var mv MatchView
			if err := mrows.Scan(&mv.LobbyID, &mv.Region, &mv.Players, &mv.Bots, &mv.LaunchedAt); err == nil {
				s.RecentMatches = append(s.RecentMatches, mv)
			}
		}
		mrows.Close()
	}

	// Deadlines for all lobbies in one shot (ZSET score = fire-at unix), so the UI can show a
	// live per-lobby countdown without a round-trip per lobby.
	deadlines := map[string]int64{}
	if zs, err := b.st.Redis.ZRangeWithScores(ctx, matching.KeyLobbyDeadlines, 0, -1).Result(); err == nil {
		for _, z := range zs {
			if id, ok := z.Member.(string); ok {
				deadlines[id] = int64(z.Score)
			}
		}
	}

	// Filling lobbies with their FULL squad+player hierarchy.
	rows, err := b.st.PG.Query(ctx,
		`SELECT lobby_id, region, rank_bucket FROM lobbies WHERE status='filling' ORDER BY created_at LIMIT 200`)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var lv LobbyView
		if err := rows.Scan(&lv.LobbyID, &lv.Region, &lv.Bucket); err != nil {
			continue
		}
		squadIDs, _ := b.st.Redis.SMembers(ctx, "lobby:"+lv.LobbyID+":squads").Result()
		sort.Strings(squadIDs)
		for _, sid := range squadIDs {
			sv := b.squadView(ctx, sid, lv.Region, lv.Bucket)
			lv.Players += len(sv.Members)
			lv.Squads = append(lv.Squads, sv)
		}
		lv.Tier, _ = b.st.Redis.HGet(ctx, "lobby:"+lv.LobbyID+":meta", "tier").Int()
		lv.DeadlineUnix = deadlines[lv.LobbyID]
		lv.Floor = matching.TierFloor(lv.Tier)
		s.Lobbies = append(s.Lobbies, lv)
	}

	// Waiting squads (open, not yet in a lobby) + queue depth per bucket.
	iter := b.st.Redis.Scan(ctx, 0, "open_squads:*", 300).Iterator()
	for iter.Next(ctx) {
		setKey := iter.Val()
		rb := setKey[len("open_squads:"):] // region:bucket
		region, bucket := splitRegionBucket(rb)
		squadIDs, _ := b.st.Redis.SMembers(ctx, setKey).Result()
		sort.Strings(squadIDs)
		for _, sid := range squadIDs {
			sv := b.squadView(ctx, sid, region, bucket)
			if len(sv.Members) == 0 {
				continue // empty shell, skip
			}
			s.QueueByBucket[rb] += len(sv.Members)
			s.TotalPlayers += len(sv.Members)
			s.SquadsForming++
			s.WaitingSquads = append(s.WaitingSquads, sv)
		}
	}

	s.DoubleBooks = b.auditDoubleBooks(ctx)
	return s, nil
}

func (b *Builder) auditDoubleBooks(ctx context.Context) int {
	violations := 0
	iter := b.st.Redis.Scan(ctx, 0, "squad:*:members", 500).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		// Bot backfill uses one synthetic squad per lobby (bots-{lobbyID}) with N bot-* ids.
		// That is labeled degradation, not a 5th human in a squad — exclude from this audit.
		if isBotSquadMembersKey(key) {
			continue
		}
		n, err := b.st.Redis.SCard(ctx, key).Result()
		if err != nil {
			continue
		}
		if n > matching.SquadCapacity {
			violations++
		}
	}
	return violations
}

func isBotSquadMembersKey(membersKey string) bool {
	return strings.HasPrefix(membersKey, "squad:bots-")
}

func splitRegionBucket(rb string) (region, bucket string) {
	for i := 0; i < len(rb); i++ {
		if rb[i] == ':' {
			return rb[:i], rb[i+1:]
		}
	}
	return rb, ""
}
