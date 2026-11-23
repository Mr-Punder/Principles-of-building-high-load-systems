//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	sqlquery "highload/hw3/db"
	"highload/hw3/internal/event"
)

func TestConsumerIntegration(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Fatal("set DATABASE_URL and KAFKA_BROKERS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	base, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	schema := "check_" + suffix
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	if _, err := base.Exec(ctx, fmt.Sprintf(sqlquery.CreateSchema, quotedSchema)); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := base.Exec(cleanup, fmt.Sprintf(sqlquery.DropSchema, quotedSchema)); err != nil {
			t.Error(err)
		}
	}()
	dsn, err := url.Parse(os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	query := dsn.Query()
	query.Set("search_path", schema)
	dsn.RawQuery = query.Encode()
	db, err := pgxpool.New(ctx, dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, sqlquery.Schema); err != nil {
		t.Fatal(err)
	}
	cfg := config{databaseURL: dsn.String(), brokers: strings.Split(os.Getenv("KAFKA_BROKERS"), ","), topic: "check-" + suffix, dlt: "check-dlt-" + suffix, group: "check-group-" + suffix, processingDelay: time.Millisecond}
	admin, err := kgo.NewClient(append(kafkaOptions(cfg), kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	create := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range []string{cfg.topic, cfg.dlt} {
		create.Topics = append(create.Topics, kmsg.CreateTopicsRequestTopic{Topic: name, NumPartitions: 3, ReplicationFactor: 3})
	}
	created, err := create.RequestWith(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range created.Topics {
		if topic.ErrorCode != 0 {
			t.Fatalf("create topic %s: %d", topic.Topic, topic.ErrorCode)
		}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		remove := kmsg.NewPtrDeleteTopicsRequest()
		for _, name := range []string{cfg.topic, cfg.dlt} {
			name := name
			remove.Topics = append(remove.Topics, kmsg.DeleteTopicsRequestTopic{Topic: &name})
		}
		if _, err := remove.RequestWith(cleanup, admin); err != nil {
			t.Error(err)
		}
	}()

	start := func(id string) func() {
		c := cfg
		c.podID = id
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- runConsumer(runCtx, db, c) }()
		var once sync.Once
		return func() {
			once.Do(func() {
				stop()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-ctx.Done():
					t.Error("consumer failed to stop")
				}
			})
		}
	}
	// Preload records before the group exists to verify earliest, and send a
	// duplicate UUID at a new Kafka offset in every partition.
	poisonIDs := map[string]int32{}
	send := func(p int32, seq int64, poison bool) *kgo.Record {
		e := event.New(fmt.Sprintf("user-%d", p), seq)
		e.Payload = json.RawMessage(fmt.Sprintf(`{"poison":%t}`, poison))
		body, _ := json.Marshal(e)
		r := &kgo.Record{Topic: cfg.topic, Partition: p, Key: []byte(e.UserID), Value: body}
		if err := admin.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if poison {
			poisonIDs[e.EventID] = p
		}
		return r
	}
	for p := int32(0); p < 3; p++ {
		first := send(p, 1, false)
		send(p, 2, true)
		send(p, 3, false)
		if err := admin.ProduceSync(ctx, &kgo.Record{Topic: cfg.topic, Partition: p, Key: first.Key, Value: first.Value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	stop1, stop2, stop3 := start("consumer-1"), start("consumer-2"), start("consumer-3")
	defer stop1()
	defer stop2()
	defer stop3()
	waitOffsets(t, ctx, admin, cfg, map[int32]int64{0: 4, 1: 4, 2: 4})
	assertCounts(t, ctx, db, 6, 3)
	checkDLT(t, ctx, cfg, poisonIDs)

	// Leaving one member forces a rebalance; the remaining group must process
	// every partition and continue from its last successful offset.
	stop1()
	for p := int32(0); p < 3; p++ {
		send(p, 4, false)
	}
	waitOffsets(t, ctx, admin, cfg, map[int32]int64{0: 5, 1: 5, 2: 5})
	assertCounts(t, ctx, db, 9, 3)
	stop2()
	stop3()
	stopRestarted := start("consumer-restarted")
	defer stopRestarted()
	send(0, 5, false)
	waitOffsets(t, ctx, admin, cfg, map[int32]int64{0: 6, 1: 5, 2: 5})
	assertCounts(t, ctx, db, 10, 3) // Restart must not replay already committed data.
	stopRestarted()
	var badMetadata int
	if err := db.QueryRow(ctx, sqlquery.InvalidMetadataCount, cfg.topic).Scan(&badMetadata); err != nil {
		t.Fatal(err)
	}
	if badMetadata != 0 {
		t.Fatalf("invalid sink metadata: %d", badMetadata)
	}

	// Infrastructure failure must return an error, not acknowledge the record
	// or misclassify it as poison. A failed DLT write must return an error too.
	closed, err := pgxpool.New(ctx, dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	e := event.New("failed-write", 1)
	e.Payload = json.RawMessage(`{"poison":false}`)
	body, _ := json.Marshal(e)
	failCtx, failCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err = process(failCtx, closed, admin, &kgo.Record{Topic: cfg.topic, Value: body}, cfg, 0)
	failCancel()
	if err == nil {
		t.Fatal("sink failure incorrectly acknowledged")
	}
	e.Payload = json.RawMessage(`{"poison":true}`)
	body, _ = json.Marshal(e)
	badDLT := cfg
	badDLT.dlt = "missing-" + suffix
	failCtx, failCancel = context.WithTimeout(ctx, 300*time.Millisecond)
	err = process(failCtx, db, admin, &kgo.Record{Topic: cfg.topic, Value: body}, badDLT, 0)
	failCancel()
	if err == nil {
		t.Fatal("DLT failure incorrectly acknowledged")
	}
	t.Log("verified sink, deduplication, DLT, commits, rebalance, restart, and failure paths")
}

func waitOffsets(t *testing.T, ctx context.Context, client *kgo.Client, cfg config, want map[int32]int64) {
	t.Helper()
	for ctx.Err() == nil {
		req := kmsg.NewPtrOffsetFetchRequest()
		group := kmsg.NewOffsetFetchRequestGroup()
		group.Group = cfg.group
		group.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: cfg.topic, Partitions: []int32{0, 1, 2}}}
		req.Groups = []kmsg.OffsetFetchRequestGroup{group}
		response, err := req.RequestWith(ctx, client)
		if err == nil {
			matched := 0
			for _, g := range response.Groups {
				if g.ErrorCode != 0 {
					continue
				}
				for _, topic := range g.Topics {
					for _, p := range topic.Partitions {
						if p.ErrorCode == 0 && p.Offset == want[p.Partition] {
							matched++
						}
					}
				}
			}
			if matched == len(want) {
				return
			}
		}
		_ = pause(ctx, 50*time.Millisecond)
	}
	t.Fatalf("timed out waiting for committed offsets %v: %v", want, ctx.Err())
}

func assertCounts(t *testing.T, ctx context.Context, db *pgxpool.Pool, wantRows, wantDuplicates int) {
	t.Helper()
	var rows, duplicates int
	if err := db.QueryRow(ctx, sqlquery.ProcessedEventCount).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, sqlquery.DuplicateCount).Scan(&duplicates); err != nil {
		t.Fatal(err)
	}
	if rows != wantRows || duplicates != wantDuplicates {
		t.Fatalf("sink=%d duplicates=%d; want %d/%d", rows, duplicates, wantRows, wantDuplicates)
	}
}

func checkDLT(t *testing.T, ctx context.Context, cfg config, expected map[string]int32) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.dlt: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	seen := map[string]bool{}
	for len(seen) < len(expected) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var e event.Event
			if err := json.Unmarshal(r.Value, &e); err != nil {
				t.Error(err)
				return
			}
			p, ok := expected[e.EventID]
			if !ok || !e.Poison() {
				t.Errorf("unexpected DLT event: %+v", e)
				return
			}
			seen[e.EventID] = true
			headers := map[string]string{}
			for _, h := range r.Headers {
				headers[h.Key] = string(h.Value)
			}
			if headers["error"] == "" || headers["source-topic"] != cfg.topic || headers["source-partition"] != strconv.Itoa(int(p)) || headers["source-offset"] != "1" {
				t.Errorf("invalid DLT headers: %v", headers)
			}
			if string(r.Key) != e.UserID {
				t.Error("DLT key changed")
			}
		})
	}
}
