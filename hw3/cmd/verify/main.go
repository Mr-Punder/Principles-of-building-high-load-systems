package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	sqlquery "highload/hw3/db"
)

func env(key, fallback string) string {
	if s := os.Getenv(key); s != "" {
		return s
	}
	return fallback
}

type snapshot struct{ generated, pending, sink, duplicates int64 }

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func readState(ctx context.Context, db queryRower) (snapshot, error) {
	var s snapshot
	err := db.QueryRow(ctx, sqlquery.VerifyState).Scan(&s.generated, &s.pending, &s.sink, &s.duplicates)
	return s, err
}

func verify(ctx context.Context) (report, error) {
	db, err := pgx.Connect(ctx, env("DATABASE_URL", "postgres://lab:lab@postgres:5432/events?sslmode=disable"))
	if err != nil {
		return report{}, err
	}
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return report{}, err
	}
	defer tx.Rollback(context.Background())
	before, err := readState(ctx, tx)
	if err != nil {
		return report{}, err
	}
	a := newAuditor()
	rows, err := tx.Query(ctx, sqlquery.VerifyExpectedEvents)
	if err != nil {
		return report{}, err
	}
	for rows.Next() {
		var e reference
		if err := rows.Scan(&e.ID, &e.UserID, &e.Seq, &e.Poison); err != nil {
			rows.Close()
			return report{}, err
		}
		a.addExpected(e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return report{}, err
	}
	rows, err = tx.Query(ctx, sqlquery.VerifyProcessedEvents)
	if err != nil {
		return report{}, err
	}
	for rows.Next() {
		var e reference
		if err := rows.Scan(&e.ID, &e.UserID, &e.Seq); err != nil {
			rows.Close()
			return report{}, err
		}
		a.addSink(e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return report{}, err
	}
	dltStable, err := readDLT(ctx, strings.Split(env("KAFKA_BROKERS", "localhost:19092,localhost:29092,localhost:39092"), ","), a)
	if err != nil {
		return report{}, err
	}
	if err := tx.Rollback(ctx); err != nil {
		return report{}, err
	}
	after, err := readState(ctx, db)
	if err != nil {
		return report{}, err
	}
	return a.finish(dltStable && before == after, before.pending, before.duplicates), nil
}

func printReport(w io.Writer, r report) {
	for _, u := range r.Users {
		fmt.Fprintf(w, "user=%s expected=%d sink=%d dlt=%d missing=%d missing_seq_first20=%v order_violations=%d\n", u.UserID, u.Expected, u.Sink, u.DLT, u.Missing, u.MissingPreview, u.OrderViolations)
	}
	fmt.Fprintf(w, "TOTAL expected=%d sink=%d dlt_unique=%d dlt_records=%d duplicates_discarded=%d missing=%d invalid=%d order_violations=%d pending_producer=%d snapshot_stable=%t complete=%t\n", r.Expected, r.Sink, r.DLTUnique, r.DLTRecords, r.Duplicates, r.Missing, r.Invalid, r.OrderViolations, r.PendingProducer, r.Stable, r.Complete)
}

func resultError(r report, mode string) error {
	if !r.Stable {
		return fmt.Errorf("data changed during verification: stop producers, drain the consumer group, then rerun")
	}
	if !r.Complete {
		return fmt.Errorf("verification failed: check missing/invalid events and pending producer deliveries; drain the group before verifying")
	}
	if mode == "user_id" && r.OrderViolations > 0 {
		return fmt.Errorf("ordering violations with KEY_MODE=user_id; compare runs on separate datasets")
	}
	return nil
}

func run() error {
	fmt.Printf("%s %s\n", env("GITHUB_LOGIN", "Mr-Punder"), time.Now().UTC().Format(time.RFC3339))
	mode := env("KEY_MODE", "user_id")
	if mode != "user_id" && mode != "none" {
		return fmt.Errorf("KEY_MODE must be user_id or none")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	r, err := verify(ctx)
	if err != nil {
		return err
	}
	printReport(os.Stdout, r)
	return resultError(r, mode)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "verify:", err)
		os.Exit(1)
	}
}
