package event

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
)

// Event is the wire format shared by producers, consumers, and verification.
type Event struct {
	EventID    string          `json:"event_id"`
	UserID     string          `json:"user_id"`
	Type       string          `json:"type"`
	Seq        int64           `json:"seq"`
	ProducedAt time.Time       `json:"produced_at"`
	Payload    json.RawMessage `json:"payload"`
}

func (e Event) Poison() bool {
	var payload struct {
		Poison bool `json:"poison"`
	}
	_ = json.Unmarshal(e.Payload, &payload)
	return payload.Poison
}

func (e Event) Validate() error {
	if _, err := uuid.Parse(e.EventID); err != nil {
		return fmt.Errorf("invalid event_id: %w", err)
	}
	if e.UserID == "" || e.Seq < 1 || e.ProducedAt.IsZero() || !json.Valid(e.Payload) {
		return fmt.Errorf("event requires user_id, positive seq, produced_at and JSON payload")
	}
	switch e.Type {
	case "page_view", "add_to_cart", "purchase":
		return nil
	default:
		return fmt.Errorf("unknown event type %q", e.Type)
	}
}

func New(userID string, seq int64) Event {
	// Two percent in expectation, not an exact quota for a finite run.
	payload, _ := json.Marshal(struct {
		Poison bool `json:"poison"`
	}{Poison: rand.IntN(100) < 2})
	return Event{
		EventID: uuid.NewString(), UserID: userID, Seq: seq,
		Type:       []string{"page_view", "add_to_cart", "purchase"}[rand.IntN(3)],
		ProducedAt: time.Now().UTC(), Payload: payload,
	}
}
