// Command StreamletInfra demonstrates checking master status before a task.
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

	elector, err := masterelection.New(client, key)
	if err != nil {
		log.Printf("create elector: %v", err)
		return
	}
	// Keep renewing until the main task loop has stopped.
	electionCtx, cancelElection := context.WithCancel(context.Background())
	defer cancelElection()
	done := make(chan error, 1)
	go func() { done <- elector.Run(electionCtx) }()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancelElection()
			if err := <-done; err != nil {
				log.Printf("stop election: %v", err)
			}
			return
		case err := <-done:
			log.Printf("election stopped: %v", err)
			return
		case <-ticker.C:
			if ctx.Err() == nil && elector.IsMaster() {
				// This task runs synchronously and finishes before shutdown.
				log.Print("running master task")
			}
		}
	}
}
