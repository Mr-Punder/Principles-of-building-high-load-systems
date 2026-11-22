package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
)

type config struct {
	podID, databaseURL, keyMode string
	brokers                     []string
	rate, users, limit          int
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func loadConfig() (config, error) {
	c := config{
		podID:       env("POD_ID", "producer-1"),
		databaseURL: env("DATABASE_URL", "postgres://lab:lab@postgres:5432/events?sslmode=disable"),
		brokers:     strings.Split(env("KAFKA_BROKERS", "localhost:19092,localhost:29092,localhost:39092"), ","),
		keyMode:     env("KEY_MODE", "user_id"),
	}
	if c.keyMode != "user_id" && c.keyMode != "none" {
		return c, fmt.Errorf("KEY_MODE must be user_id or none")
	}
	for _, setting := range []struct {
		name               string
		target             *int
		fallback, min, max int
	}{
		{"RATE_PER_SECOND", &c.rate, 20, 1, 1000000},
		{"USERS_PER_PRODUCER", &c.users, 10, 1, 100000},
		{"EVENTS_PER_PRODUCER", &c.limit, 0, 0, 1000000000},
	} {
		n, err := strconv.Atoi(env(setting.name, strconv.Itoa(setting.fallback)))
		if err != nil || n < setting.min || n > setting.max {
			return c, fmt.Errorf("%s must be an integer in [%d, %d]", setting.name, setting.min, setting.max)
		}
		*setting.target = n
	}
	return c, nil
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	c, err := loadConfig()
	if err == nil {
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		err = runProducer(ctx, c)
		cancel()
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("producer stopped with error", "error", err)
		os.Exit(1)
	}
	slog.Info("producer stopped")
}
