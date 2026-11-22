package event

import (
	"encoding/json"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	EventID    string          `json:"event_id"`
	UserID     string          `json:"user_id"`
	Type       string          `json:"type"`
	Seq        int64           `json:"seq"`
	ProducedAt time.Time       `json:"produced_at"`
	Payload    json.RawMessage `json:"payload"`
}

func New(userID string, seq int64) Event {
	payload, _ := json.Marshal(struct {
		Poison bool `json:"poison"`
	}{Poison: rand.IntN(100) < 2})
	return Event{
		EventID: uuid.NewString(), UserID: userID, Seq: seq,
		Type:       []string{"page_view", "add_to_cart", "purchase"}[rand.IntN(3)],
		ProducedAt: time.Now().UTC(), Payload: payload,
	}
}
