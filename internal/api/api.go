// Package api is the player-facing REST edge + the demo dashboard (DESIGN.md: REST + WebSocket).
package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/enact/matchmaker/internal/consumer"
	"github.com/enact/matchmaker/internal/matching"
	"github.com/enact/matchmaker/internal/ownership"
	"github.com/enact/matchmaker/internal/readmodel"
	"github.com/enact/matchmaker/internal/sim"
	"github.com/gorilla/websocket"
)

type Server struct {
	m      *matching.Matcher
	rm     *readmodel.Builder
	sim    *sim.Simulator
	alloc  *consumer.RetryingAllocator
	evlog  *consumer.EventLog
	owner  *ownership.Owner // may be nil (single-node / Kafka absent)
	nodeID string
}

func New(m *matching.Matcher, rm *readmodel.Builder, s *sim.Simulator, alloc *consumer.RetryingAllocator, evlog *consumer.EventLog, owner *ownership.Owner, nodeID string) *Server {
	return &Server{m: m, rm: rm, sim: s, alloc: alloc, evlog: evlog, owner: owner, nodeID: nodeID}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	// Player edge.
	mux.HandleFunc("POST /queue/join", s.handleJoin)
	mux.HandleFunc("POST /party", s.handleParty)
	mux.HandleFunc("POST /heartbeat", s.handleHeartbeat)
	// Dashboard read side (§8.4): cached snapshot, served without touching the hot path.
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("GET /ws", s.handleWS)
	mux.HandleFunc("GET /events", s.handleEvents) // Kafka event log (from the eventlog consumer)
	// Demo/chaos control.
	mux.HandleFunc("POST /sim/spawn", s.handleSpawn)
	mux.HandleFunc("POST /sim/kill", s.handleKill)
	// Kafka fault injection (retry/DLQ demo): make the next N consumed events fail.
	mux.HandleFunc("POST /fault/transient", s.handleFaultTransient)
	mux.HandleFunc("POST /fault/poison", s.handleFaultPoison)
	// Static dashboard.
	mux.HandleFunc("GET /", s.handleIndex)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// dashboardPayload = the poll-based snapshot (§8.4) PLUS the Kafka-derived facts (allocator
// provisioning count + the event-log ring). Blending a materialized snapshot with the event
// stream is realistic CQRS: live state from the snapshot, durable event facts from Kafka.
func (s *Server) payload() map[string]any {
	provisioned, retried, dlq := s.alloc.Stats()
	owned := []int{}
	if s.owner != nil {
		owned = s.owner.OwnedPartitions()
	}
	return map[string]any{
		"snapshot":         s.rm.Latest(),
		"provisioned":      provisioned,
		"retried":          retried,
		"dlq":              dlq,
		"kafka_events":     s.evlog.Recent(),
		"node_id":          s.nodeID,
		"owned_partitions": owned, // which of the 12 lobby-partitions THIS node owns (§11)
	}
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.payload())
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.evlog.Recent())
}

func (s *Server) handleFaultTransient(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	if n <= 0 {
		n = 1
	}
	s.alloc.Faults().InjectTransient(n)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleFaultPoison(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	if n <= 0 {
		n = 1
	}
	s.alloc.Faults().InjectPoison(n)
	w.WriteHeader(http.StatusNoContent)
}

var upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

// handleWS pushes the combined payload to the dashboard every second (§8.4: serves the cache,
// never the hot path).
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	t := time.NewTicker(1 * time.Second)
	defer t.Stop()
	for range t.C {
		if err := conn.WriteJSON(s.payload()); err != nil {
			return // client gone
		}
	}
}

func (s *Server) handleSpawn(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	n, _ := strconv.Atoi(q.Get("n"))
	if n <= 0 {
		n = 100
	}
	if n > 50000 {
		n = 50000 // cap so a demo click can't OOM the box
	}
	region := q.Get("region") // "" = random across regions
	bucket := q.Get("bucket") // "" = random across buckets
	spawned := s.sim.SpawnInto(r.Context(), n, region, bucket)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"spawned": spawned, "active": s.sim.Active()})
}

// handleKill kills either a specific player (?player=id) or one arbitrary player.
func (s *Server) handleKill(w http.ResponseWriter, r *http.Request) {
	player := r.URL.Query().Get("player")
	var killed string
	if player != "" {
		if s.sim.Kill(r.Context(), player) {
			killed = player
		} else {
			killed = player // forced disconnect even if not a tracked sim player
		}
	} else {
		killed = s.sim.KillOne(r.Context())
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"killed": killed})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

type joinReq struct {
	PlayerID string `json:"player_id"`
	Region   string `json:"region"`
	MMR      int    `json:"mmr"`
}

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	var req joinReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.PlayerID == "" || req.Region == "" {
		http.Error(w, "player_id and region required", http.StatusBadRequest)
		return
	}
	res, err := s.m.Join(r.Context(), req.PlayerID, req.Region, req.MMR)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(res)
}

type heartbeatReq struct {
	PlayerID string `json:"player_id"`
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req heartbeatReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PlayerID == "" {
		http.Error(w, "player_id required", http.StatusBadRequest)
		return
	}
	if err := s.m.Heartbeat(r.Context(), req.PlayerID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type partyReq struct {
	PartyID  string   `json:"party_id"`
	Members  []string `json:"members"`
	Region   string   `json:"region"`
	MMR      int      `json:"mmr"`
	IsLocked bool     `json:"is_locked"`
}

func (s *Server) handleParty(w http.ResponseWriter, r *http.Request) {
	var req partyReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.PartyID == "" || req.Region == "" || len(req.Members) < 1 || len(req.Members) > 4 {
		http.Error(w, "party_id, region, and 1..4 members required", http.StatusBadRequest)
		return
	}
	res, err := s.m.JoinParty(r.Context(), matching.Party{
		PartyID:  req.PartyID,
		Members:  req.Members,
		Region:   req.Region,
		MMR:      req.MMR,
		IsLocked: req.IsLocked,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(res)
}
