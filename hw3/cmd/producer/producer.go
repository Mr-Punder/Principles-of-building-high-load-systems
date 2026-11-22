package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"highload/hw3/internal/event"
)

const databaseTimeout = 10 * time.Second

func runProducer(ctx context.Context, c config) (resultErr error) {
	connectCtx, cancel := context.WithTimeout(ctx, databaseTimeout)
	db, err := pgx.Connect(connectCtx, c.databaseURL)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
		defer cancel()
		_ = db.Close(closeCtx)
	}()
	// This same connection owns the lock AND journals every generated event.
	// Losing the ownership session prevents further generation.
	lockCtx, cancel := context.WithTimeout(ctx, databaseTimeout)
	var locked bool
	err = db.QueryRow(lockCtx, "SELECT pg_try_advisory_lock(hashtextextended($1, 1))", c.podID).Scan(&locked)
	cancel()
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("producer %s already owns these users", c.podID)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.brokers...), kgo.ClientID(c.podID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// franz-go enables idempotence by default. Do not use DisableIdempotentWrite.
		kgo.RecordDeliveryTimeout(2*time.Minute),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
		defer cancel()
		if err := client.Flush(flushCtx); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("flush: %w", err))
		} else {
			slog.Info("producer buffer flushed", "pod", c.podID)
		}
	}()

	p := producer{config: c, db: db, client: client}
	// A failed acknowledgement may mean Kafka already accepted the record.
	// Replay the original UUID; the consumer will deduplicate across restarts.
	if err := p.recoverPending(ctx); err != nil {
		return err
	}
	seqs := make([]int64, c.users)
	for i := range seqs {
		queryCtx, cancel := context.WithTimeout(ctx, databaseTimeout)
		err := db.QueryRow(queryCtx, "SELECT coalesce(max(seq), 0) FROM generated_events WHERE user_id = $1", p.userID(i)).Scan(&seqs[i])
		cancel()
		if err != nil {
			return err
		}
	}

	ticker := time.NewTicker(time.Second / time.Duration(c.rate))
	defer ticker.Stop()
	slog.Info("producer started", "pod", c.podID, "key_mode", c.keyMode, "rate", c.rate, "users", c.users)
	for n := 0; c.limit == 0 || n < c.limit; n++ {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		i := n % c.users
		seqs[i]++
		e := event.New(p.userID(i), seqs[i])
		body, err := json.Marshal(e)
		if err != nil {
			return err
		}
		// Once started, journal + delivery finish independently of SIGTERM.
		// Synchronous delivery applies backpressure instead of dropping events
		// when brokers cannot keep up with the requested generation rate.
		writeCtx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
		_, err = db.Exec(writeCtx, "INSERT INTO generated_events(event_id,producer_id,user_id,seq,body) VALUES ($1,$2,$3,$4,$5)", e.EventID, c.podID, e.UserID, e.Seq, body)
		cancel()
		if err != nil {
			return fmt.Errorf("journal event %s: %w", e.EventID, err)
		}
		if err := p.send(e, body); err != nil {
			return err
		}
	}
	slog.Info("generation complete", "pod", c.podID, "events", c.limit)
	return nil
}

type producer struct {
	config config
	db     *pgx.Conn
	client *kgo.Client
}

func (p *producer) userID(n int) string { return fmt.Sprintf("%s-user-%d", p.config.podID, n) }

func (p *producer) send(e event.Event, body []byte) error {
	var key []byte
	if p.config.keyMode == "user_id" {
		key = []byte(e.UserID)
	}
	deliveryCtx, cancel := context.WithTimeout(context.Background(), 125*time.Second)
	defer cancel()
	results := p.client.ProduceSync(deliveryCtx, &kgo.Record{Topic: "events", Key: key, Value: body})
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("delivery failed for %s; retained in journal: %w", e.EventID, err)
	}
	ackCtx, cancelAck := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancelAck()
	if _, err := p.db.Exec(ackCtx, "UPDATE generated_events SET acknowledged = true WHERE event_id = $1", e.EventID); err != nil {
		return fmt.Errorf("journal acknowledgement %s: %w", e.EventID, err)
	}
	record := results[0].Record
	slog.Info("produced", "pod", p.config.podID, "event_id", e.EventID, "user_id", e.UserID, "seq", e.Seq, "partition", record.Partition, "offset", record.Offset)
	return nil
}

func (p *producer) recoverPending(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, databaseTimeout)
	rows, err := p.db.Query(queryCtx, "SELECT body FROM generated_events WHERE producer_id = $1 AND NOT acknowledged ORDER BY user_id, seq", p.config.podID)
	if err != nil {
		cancel()
		return err
	}
	var pending [][]byte
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			rows.Close()
			cancel()
			return err
		}
		pending = append(pending, body)
	}
	err = rows.Err()
	rows.Close()
	cancel()
	if err != nil {
		return err
	}
	for _, body := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		var e event.Event
		if err := json.Unmarshal(body, &e); err != nil {
			return err
		}
		slog.Info("replaying pending event", "pod", p.config.podID, "event_id", e.EventID, "seq", e.Seq)
		if err := p.send(e, body); err != nil {
			return err
		}
	}
	return nil
}
