package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	sqlquery "highload/hw3/db"
	"highload/hw3/internal/event"
)

func runConsumer(ctx context.Context, db *pgxpool.Pool, cfg config) error {
	id := cfg.podID
	delay, commitDelay := cfg.processingDelay, cfg.commitDelay
	// Poll and callbacks cannot overlap while a batch is being processed.
	// Only successfully written / DLT-acknowledged records enter pending.
	pending := make(map[int32]*kgo.Record)
	commit := func(client *kgo.Client) error {
		if len(pending) == 0 {
			return nil
		}
		records := make([]*kgo.Record, 0, len(pending))
		for _, record := range pending {
			records = append(records, record)
		}
		commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.CommitRecords(commitCtx, records...); err != nil {
			return err
		}
		for _, record := range records {
			slog.Info("offset committed", "pod", id, "partition", record.Partition, "next_offset", record.Offset+1)
		}
		clear(pending)
		return nil
	}
	opts := append(kafkaOptions(cfg),
		kgo.ConsumerGroup(cfg.group),
		kgo.ConsumeTopics(cfg.topic),
		kgo.DisableAutoCommit(),
		// A new group must read events already produced before it started.
		// Existing valid committed offsets always take priority over earliest.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(3*time.Second),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
			slog.Info("partitions assigned", "pod", id, "partitions", partitions)
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, c *kgo.Client, partitions map[string][]int32) {
			slog.Info("partitions revoked", "pod", id, "partitions", partitions)
			if err := commit(c); err != nil {
				slog.Error("revoke commit failed; records may be redelivered", "error", err)
			}
			// Ownership is gone even if the commit failed; never commit these
			// offsets later under a new assignment.
			clear(pending)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
			slog.Warn("partitions lost; no commit", "pod", id, "partitions", partitions)
			clear(pending)
		}),
	)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	slog.Info("consumer started", "pod", id, "group", cfg.group)
	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 10)
		if ctx.Err() != nil {
			client.AllowRebalance()
			break
		}
		if errors := fetches.Errors(); len(errors) > 0 {
			for _, err := range errors {
				slog.Error("fetch failed", "partition", err.Partition, "error", err.Err)
			}
			// Other partitions in this fetch may still contain valid records.
			if fetches.NumRecords() == 0 {
				client.AllowRebalance()
				if err := pause(ctx, time.Second); err != nil {
					break
				}
				continue
			}
		}
		// Finish the fetched batch on SIGTERM before returning partitions.
		batchCtx, cancel := context.WithTimeout(context.Background(), 125*time.Second)
		var processErr error
		fetches.EachRecord(func(record *kgo.Record) {
			if processErr != nil {
				return
			}
			slog.Info("processing", "pod", id, "partition", record.Partition, "offset", record.Offset)
			processErr = process(batchCtx, db, client, record, cfg, delay)
			if processErr == nil {
				pending[record.Partition] = record
			}
		})
		cancel()
		if processErr != nil {
			// Close triggers revoke and commits only the successful prefix.
			return processErr
		}
		if commitDelay > 0 {
			_ = pause(ctx, commitDelay)
		}
		err := commit(client)
		client.AllowRebalance()
		if err != nil {
			return fmt.Errorf("commit failed (safe to restart): %w", err)
		}
	}
	return nil
}

func process(ctx context.Context, db *pgxpool.Pool, client *kgo.Client, record *kgo.Record, cfg config, delay time.Duration) error {
	pod := cfg.podID
	var e event.Event
	decodeErr := json.Unmarshal(record.Value, &e)
	var failure error
	if decodeErr != nil {
		failure = fmt.Errorf("invalid event JSON: %w", decodeErr)
	} else if err := e.Validate(); err != nil {
		failure = err
	} else if e.Poison() {
		failure = fmt.Errorf("poison event %s", e.EventID)
	}
	if failure != nil {
		for attempt := 1; attempt <= 3; attempt++ {
			if err := pause(ctx, delay); err != nil {
				return err
			}
			slog.Warn("processing failed", "event_id", e.EventID, "attempt", attempt, "error", failure)
		}
		dlt := &kgo.Record{Topic: cfg.dlt, Key: record.Key, Value: record.Value, Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(failure.Error())},
			{Key: "source-topic", Value: []byte(record.Topic)},
			{Key: "source-partition", Value: []byte(strconv.Itoa(int(record.Partition)))},
			{Key: "source-offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		}}
		if err := client.ProduceSync(ctx, dlt).FirstErr(); err != nil {
			return fmt.Errorf("DLT delivery failed: %w", err)
		}
		slog.Info("sent to DLT", "event_id", e.EventID, "partition", record.Partition, "offset", record.Offset)
		return nil
	}
	if err := pause(ctx, delay); err != nil {
		return err
	}
	// Database failures are infrastructure failures, not poison events. Keep
	// retrying the same record, never send it to DLT or skip its offset.
	for {
		duplicate, err := writeSink(ctx, db, e, record, pod)
		if err == nil {
			slog.Info("written to sink", "pod", pod, "event_id", e.EventID, "seq", e.Seq, "duplicate", duplicate)
			return nil
		}
		slog.Error("sink write failed; retrying", "event_id", e.EventID, "error", err)
		if err := pause(ctx, time.Second); err != nil {
			return err
		}
	}
}

func writeSink(ctx context.Context, db *pgxpool.Pool, e event.Event, record *kgo.Record, pod string) (bool, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()
	// Serialize writes for the same user. write_id then reflects durable write
	// order, including when KEY_MODE=none delivers a user's events concurrently.
	if _, err := tx.Exec(ctx, sqlquery.LockUser, e.UserID); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, sqlquery.InsertProcessedEvent, e.EventID, e.UserID, e.Seq, pod, record.Topic, record.Partition, record.Offset)
	if err != nil {
		return false, err
	}
	duplicate := tag.RowsAffected() == 0
	if duplicate {
		if _, err := tx.Exec(ctx, sqlquery.IncrementDuplicateCount, pod); err != nil {
			return false, err
		}
	}
	return duplicate, tx.Commit(ctx)
}
