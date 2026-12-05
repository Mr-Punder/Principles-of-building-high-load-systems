package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	key             = "hw4:leaderboard"
	players         = 1000
	writers         = 2
	roundsPerWriter = 5
	rounds          = writers * roundsPerWriter
)

func playRound(ctx context.Context, db *redis.Client) error {
	for id := 1; id <= players; id++ {
		player := redis.Z{Member: fmt.Sprintf("player-%d", id), Score: float64(id)}
		if err := db.ZAddArgsIncr(ctx, key, redis.ZAddArgs{Members: []redis.Z{player}}).Err(); err != nil {
			return fmt.Errorf("начисление очков игроку %d: %w", id, err)
		}
	}
	return nil
}

func run(ctx context.Context, db *redis.Client) error {
	if err := db.Del(ctx, key).Err(); err != nil {
		return err
	}
	start := time.Now()
	results := make(chan error, writers)
	for range writers {
		go func() {
			for range roundsPerWriter {
				if err := playRound(ctx, db); err != nil {
					results <- err
					return
				}
			}
			results <- nil
		}()
	}
	var firstErr error
	for range writers {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return firstErr
	}
	elapsed := time.Since(start)
	count, err := db.ZCard(ctx, key).Result()
	if err != nil {
		return err
	}
	if count != players {
		return fmt.Errorf("игроков %d, ожидалось %d", count, players)
	}
	top, err := db.ZRevRangeWithScores(ctx, key, 0, 9).Result()
	if err != nil {
		return err
	}
	if len(top) != 10 {
		return fmt.Errorf("в топ-10 получено %d игроков", len(top))
	}
	for rank, entry := range top {
		id := players - rank
		if entry.Member != fmt.Sprintf("player-%d", id) || entry.Score != float64(id*rounds) {
			return fmt.Errorf("неверный результат на месте %d: %v", rank+1, entry)
		}
	}
	fmt.Printf("updates=%d players=%d writers=%d elapsed=%s\n", players*rounds, count, writers, elapsed.Round(time.Millisecond))
	for rank, entry := range top {
		fmt.Printf("%2d. %s  %.0f\n", rank+1, entry.Member, entry.Score)
	}
	return nil
}

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	db := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	defer db.Close()
	if err := run(context.Background(), db); err != nil {
		log.Fatal(err)
	}
}
