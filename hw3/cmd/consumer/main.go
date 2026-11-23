package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type config struct {
	podID, databaseURL, topic, dlt, group string
	brokers                               []string
	processingDelay, commitDelay          time.Duration
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func loadConfig() (config, error) {
	c := config{
		podID:       env("POD_ID", "consumer-1"),
		databaseURL: env("DATABASE_URL", "postgres://lab:lab@postgres:5432/events?sslmode=disable"),
		brokers:     strings.Split(env("KAFKA_BROKERS", "localhost:19092,localhost:29092,localhost:39092"), ","),
		topic:       "events", dlt: "events.dlt", group: "events-processor",
	}
	for _, setting := range []struct {
		name          string
		target        *time.Duration
		fallback, max int
	}{
		{"PROCESSING_DELAY_MS", &c.processingDelay, 20, 5000},
		{"COMMIT_DELAY_MS", &c.commitDelay, 0, 60000},
	} {
		n, err := strconv.Atoi(env(setting.name, strconv.Itoa(setting.fallback)))
		if err != nil || n < 0 || n > setting.max {
			return c, fmt.Errorf("%s must be an integer in [0, %d]", setting.name, setting.max)
		}
		*setting.target = time.Duration(n) * time.Millisecond
	}
	return c, nil
}

func kafkaOptions(c config) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(c.brokers...), kgo.ClientID(c.podID),
		// DLT delivery also requires all ISR acknowledgements. Idempotent
		// producing is enabled by franz-go by default.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(2 * time.Minute),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	}
}

func pause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func run(ctx context.Context) error {
	c, err := loadConfig()
	if err != nil {
		return err
	}
	db, err := pgxpool.New(ctx, c.databaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = db.Ping(pingCtx)
	cancel()
	if err != nil {
		return err
	}
	return runConsumer(ctx, db, c)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	if err := run(ctx); err != nil {
		slog.Error("consumer stopped with error", "error", err)
		os.Exit(1)
	}
	slog.Info("consumer stopped")
}
