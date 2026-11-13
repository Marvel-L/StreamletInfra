// Package masterelection selects a master instance using a Redis lease.
package masterelection

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	leaseTTL         = 40 * time.Second
	electionInterval = 10 * time.Second
	operationTimeout = 3 * time.Second
)

var renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

// Elector competes for one Redis key. The caller owns the Redis client.
type Elector struct {
	client  redis.UniversalClient
	key     string
	until   atomic.Pointer[time.Time]
	running atomic.Bool
}

// New creates an elector. Contenders must use the same Redis and key.
// Configure the client with ContextTimeoutEnabled: true.
func New(client redis.UniversalClient, key string) (*Elector, error) {
	if client == nil || key == "" {
		return nil, errors.New("Redis client and election key are required")
	}
	return &Elector{client: client, key: key}, nil
}

// IsMaster reports whether the locally recorded lease is still valid.
// It does not prevent ownership changing after this check.
func (e *Elector) IsMaster() bool {
	until := e.until.Load()
	return until != nil && time.Now().Before(*until)
}

// Run immediately competes, then acquires or renews every 10 seconds.
// Redis errors clear master status and are logged before the next attempt.
// Cancel ctx to stop and release the lease; stop business tasks first.
// Concurrent Run calls on the same elector are rejected.
func (e *Elector) Run(ctx context.Context) (err error) {
	if !e.running.CompareAndSwap(false, true) {
		return errors.New("election is already running")
	}
	defer e.running.Store(false)
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return fmt.Errorf("generate election token: %w", err)
	}
	token := hex.EncodeToString(random)
	defer func() {
		e.until.Store(nil)
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), operationTimeout)
		defer cancel()
		if releaseErr := releaseScript.Run(releaseCtx, e.client, []string{e.key}, token).Err(); releaseErr != nil {
			err = fmt.Errorf("release master lease: %w", releaseErr)
		}
	}()
	ticker := time.NewTicker(electionInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := e.tryLock(ctx, token); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "master election failed", "key", e.key, "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func (e *Elector) tryLock(ctx context.Context, token string) error {
	// Count TTL from request start, rather than adding network time to it.
	until := time.Now().Add(leaseTTL)
	opCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var acquired bool
	var err error
	if e.IsMaster() {
		var result int64
		result, err = renewScript.Run(opCtx, e.client, []string{e.key}, token, leaseTTL.Milliseconds()).Int64()
		acquired = result == 1
	} else {
		acquired, err = e.client.SetNX(opCtx, e.key, token, leaseTTL).Result()
	}
	if err != nil || !acquired || opCtx.Err() != nil {
		e.until.Store(nil)
		if err == nil {
			err = opCtx.Err()
		}
		return err
	}
	e.until.Store(&until)
	return nil
}
