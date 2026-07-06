package consumer

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// EventLog is a SECOND, independent consumer of the same match-lifecycle topic. Its own group
// => its own offset, wholly independent of the Allocator. It keeps a ring buffer of recent
// events for the dashboard's "match events (from Kafka)" panel — proving the events reaching
// the UI are the real, durable, replayable log, not client-side guesses. This is the
// multi-consumer fan-out (§9.1): the matcher emitted once; allocator AND event-log both react.
type EventLog struct {
	brokers []string
	topic   string

	mu   sync.Mutex
	ring []Event
	max  int
}

type Event struct {
	Type    string `json:"type"`
	LobbyID string `json:"lobby_id"`
	Region  string `json:"region"`
	Players int    `json:"players"`
	Bots    int    `json:"bots"`
	AtUnix  int64  `json:"at_unix"`
	Offset  int64  `json:"offset"`
	Part    int    `json:"partition"`
}

func NewEventLog(brokers []string, topic string) *EventLog {
	return &EventLog{brokers: brokers, topic: topic, max: 50}
}

func (e *EventLog) Run(ctx context.Context) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     e.brokers,
		Topic:       e.topic,
		GroupID:     "dashboard-eventlog", // DIFFERENT group from allocator => independent offset
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()
	log.Printf("eventlog: consuming %s as group dashboard-eventlog", e.topic)
	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		var p matchLaunched
		_ = json.Unmarshal(msg.Value, &p)
		evType := "match.launched"
		for _, h := range msg.Headers {
			if h.Key == "event_type" {
				evType = string(h.Value)
			}
		}
		e.push(Event{
			Type: evType, LobbyID: p.LobbyID, Region: p.Region,
			Players: p.Players, Bots: p.Bots,
			AtUnix: msg.Time.Unix(), Offset: msg.Offset, Part: msg.Partition,
		})
	}
}

func (e *EventLog) push(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ring = append(e.ring, ev)
	if len(e.ring) > e.max {
		e.ring = e.ring[len(e.ring)-e.max:]
	}
}

// Recent returns the most-recent events, newest first (for the dashboard).
func (e *EventLog) Recent() []Event {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Event, len(e.ring))
	for i, ev := range e.ring {
		out[len(e.ring)-1-i] = ev
	}
	return out
}
