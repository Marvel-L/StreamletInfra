// Command StreamletInfra demonstrates running a task on the elected instance.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Marvel-L/StreamletInfra/masterelection"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	address := os.Getenv("REDIS_ADDR")
	if address == "" {
		address = "localhost:6379"
	}
	key := os.Getenv("ELECTION_KEY")
	if key == "" {
		key = "streamletinfra:example:master"
	}
	client := redis.NewClient(&redis.Options{
		Addr:                  address,
		Username:              os.Getenv("REDIS_USERNAME"),
		Password:              os.Getenv("REDIS_PASSWORD"),
		ContextTimeoutEnabled: true,
	})
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("close Redis: %v", err)
		}
	}()

	elector, err := masterelection.New(masterelection.NewRedisBackend(client), masterelection.Config{
		Key:      key,
		Identity: os.Getenv("HOSTNAME"),
	})
	if err != nil {
		log.Printf("create elector: %v", err)
		return
	}
	if err := elector.Run(ctx, func(leaderCtx context.Context) error {
		log.Print("became master")
		defer log.Print("master task stopped")
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-leaderCtx.Done():
				return nil
			case <-ticker.C:
				if leaderCtx.Err() != nil {
					return nil
				}
				// Replace this with work that observes leaderCtx cancellation.
				log.Print("running master task")
			}
		}
	}); err != nil {
		log.Printf("election stopped: %v", err)
	}
}
