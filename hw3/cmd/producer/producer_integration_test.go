//go:build integration

package main

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"highload/hw3/internal/event"
)

// Run against the Compose network. Every test owns a distinct user namespace;
// it does not truncate tables, remove topics, or reset existing offsets.
func TestProducerIntegration(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Fatal("set DATABASE_URL and KAFKA_BROKERS for integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	c := config{podID: "check-" + uuid.NewString(), databaseURL: os.Getenv("DATABASE_URL"), brokers: strings.Split(os.Getenv("KAFKA_BROKERS"), ","), keyMode: "user_id", rate: 200, users: 3, limit: 30}

	t.Run("restart and pending recovery", func(t *testing.T) {
		for range 2 {
			if err := runProducer(ctx, c); err != nil {
				t.Fatal(err)
			}
		}
		pending := event.New(c.podID+"-user-0", 21)
		body, _ := json.Marshal(pending)
		if _, err := db.Exec(ctx, "INSERT INTO generated_events(event_id,producer_id,user_id,seq,body) VALUES($1,$2,$3,$4,$5)", pending.EventID, c.podID, pending.UserID, pending.Seq, body); err != nil {
			t.Fatal(err)
		}
		resume := c
		resume.limit = 1
		if err := runProducer(ctx, resume); err != nil {
			t.Fatal(err)
		}
		var count, unacked int
		if err := db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE NOT acknowledged) FROM generated_events WHERE producer_id=$1", c.podID).Scan(&count, &unacked); err != nil {
			t.Fatal(err)
		}
		if count != 62 || unacked != 0 {
			t.Fatalf("count=%d unacked=%d", count, unacked)
		}
		checkRecords(t, ctx, db, c)
	})
	t.Run("null keys", func(t *testing.T) {
		unkeyed := c
		unkeyed.podID += "-none"
		unkeyed.keyMode = "none"
		unkeyed.users = 1
		unkeyed.limit = 400
		if err := runProducer(ctx, unkeyed); err != nil {
			t.Fatal(err)
		}
		checkRecords(t, ctx, db, unkeyed)
	})
	t.Run("exclusive user ownership and graceful cancellation", func(t *testing.T) {
		owner := c
		owner.podID += "-owner"
		owner.limit = 0
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- runProducer(runCtx, owner) }()
		defer func() {
			stop()
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
				var pending int
				if err := db.QueryRow(ctx, "SELECT count(*) FROM generated_events WHERE producer_id=$1 AND NOT acknowledged", owner.podID).Scan(&pending); err != nil {
					t.Error(err)
				} else if pending != 0 {
					t.Errorf("%d events left unacknowledged after graceful stop", pending)
				}
			case <-ctx.Done():
				t.Error("producer failed to stop")
			}
		}()
		for {
			var count int
			if err := db.QueryRow(ctx, "SELECT count(*) FROM generated_events WHERE producer_id=$1", owner.podID).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count > 0 {
				break
			}
			select {
			case err := <-done:
				done <- err
				t.Fatalf("producer exited before ownership check: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		duplicate := owner
		duplicate.limit = 1
		if err := runProducer(ctx, duplicate); err == nil || !strings.Contains(err.Error(), "already owns") {
			t.Fatalf("expected ownership rejection, got %v", err)
		}
		stop()
	})
}

func checkRecords(t *testing.T, ctx context.Context, db *pgx.Conn, c config) {
	t.Helper()
	rows, err := db.Query(ctx, "SELECT body FROM generated_events WHERE producer_id=$1", c.podID)
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]event.Event{}
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		var e event.Event
		if err := json.Unmarshal(body, &e); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		expected[e.EventID] = e
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(c.brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"events": {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	seen := map[string]bool{}
	lastSeq := map[string]int64{}
	partitions := map[string]int32{}
	for len(seen) < len(expected) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("received %d/%d records: %v", len(seen), len(expected), ctx.Err())
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			var e event.Event
			if err := json.Unmarshal(record.Value, &e); err != nil {
				t.Error(err)
				return
			}
			want, ok := expected[e.EventID]
			if !ok {
				return
			}
			if seen[e.EventID] {
				t.Errorf("unexpected duplicate event %s", e.EventID)
				return
			}
			seen[e.EventID] = true
			if e.UserID != want.UserID || e.Seq != want.Seq || e.Type != want.Type || !e.ProducedAt.Equal(want.ProducedAt) {
				t.Errorf("event differs from journal: %+v", e)
			}
			var gotPayload, wantPayload any
			_ = json.Unmarshal(e.Payload, &gotPayload)
			_ = json.Unmarshal(want.Payload, &wantPayload)
			if !reflect.DeepEqual(gotPayload, wantPayload) {
				t.Errorf("payload differs from journal for %s", e.EventID)
			}
			if _, err := uuid.Parse(e.EventID); err != nil {
				t.Error(err)
			}
			if e.Type != "page_view" && e.Type != "add_to_cart" && e.Type != "purchase" {
				t.Errorf("invalid type: %s", e.Type)
			}
			if !json.Valid(e.Payload) || e.ProducedAt.IsZero() {
				t.Errorf("invalid event: %+v", e)
			}
			if c.keyMode == "none" {
				if record.Key != nil {
					t.Error("expected null Kafka key")
				}
				return
			}
			if string(record.Key) != e.UserID {
				t.Errorf("key=%q user_id=%q", record.Key, e.UserID)
			}
			if p, exists := partitions[e.UserID]; exists && p != record.Partition {
				t.Errorf("user spans partitions: %s", e.UserID)
			}
			partitions[e.UserID] = record.Partition
			if e.Seq != lastSeq[e.UserID]+1 {
				t.Errorf("user %s: seq %d after %d", e.UserID, e.Seq, lastSeq[e.UserID])
			}
			lastSeq[e.UserID] = e.Seq
		})
	}
	t.Logf("verified %d Kafka records (%s)", len(seen), c.keyMode)
}
