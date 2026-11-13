// Package masterelection coordinates a cancellable master task across instances.
package masterelection

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

var (
	// ErrAlreadyRunning means Run is already active on this Elector.
	ErrAlreadyRunning = errors.New("master election is already running")
	// ErrLeadershipLost means the lease expired or could not be renewed safely.
	ErrLeadershipLost = errors.New("master lease lost")
)

// Backend implements an atomic, expiring lease. Renew and Release must compare
// the token before changing the lease. Implementations must observe ctx.
type Backend interface {
	Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error)
	Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, key, token string) error
}

// Config controls one election. All contenders must use the same backend and Key.
// Zero durations select defaults; negative durations are invalid.
type Config struct {
	Key              string
	Identity         string
	TTL              time.Duration
	RenewInterval    time.Duration
	RetryInterval    time.Duration
	OperationTimeout time.Duration
}

// Elector owns one election loop and provides a concurrency-safe local status.
type Elector struct {
	backend  Backend
	config   Config
	running  atomic.Bool
	isMaster atomic.Bool
}

// New creates an elector. Defaults are TTL 40s, renewal 10s, retry 5s and
// operation timeout 3s. Renewal interval plus timeout must be less than TTL.
func New(backend Backend, config Config) (*Elector, error) {
	if backend == nil {
		return nil, errors.New("master election backend is required")
	}
	if config.Key == "" {
		return nil, errors.New("master election key is required")
	}
	if config.TTL == 0 {
		config.TTL = 40 * time.Second
	}
	if config.RenewInterval == 0 {
		config.RenewInterval = 10 * time.Second
	}
	if config.RetryInterval == 0 {
		config.RetryInterval = 5 * time.Second
	}
	if config.OperationTimeout == 0 {
		config.OperationTimeout = 3 * time.Second
	}
	if config.TTL < time.Millisecond || config.RenewInterval <= 0 ||
		config.RetryInterval <= 0 || config.OperationTimeout <= 0 {
		return nil, errors.New("TTL must be at least 1ms and election intervals must be positive")
	}
	// Redis stores millisecond TTLs. Use the same precision for local expiry.
	config.TTL = config.TTL.Truncate(time.Millisecond)
	if config.RenewInterval >= config.TTL ||
		config.OperationTimeout >= config.TTL-config.RenewInterval {
		return nil, errors.New("renew interval plus operation timeout must be less than TTL")
	}
	return &Elector{backend: backend, config: config}, nil
}

// IsMaster reports local lease status. It is informational, not a fencing check
// or a substitute for observing the context passed to the master task.
func (e *Elector) IsMaster() bool {
	return e.isMaster.Load()
}

// Run competes until it acquires a lease, then runs task once. On cancellation
// it cancels task, renews while task drains, and releases after task returns.
// On renewal failure or expiry it cancels task and returns ErrLeadershipLost
// after task returns. Backend errors while competing return immediately.
//
// task must observe cancellation and join its own goroutines before returning.
// A completed Run can be called again; concurrent calls are rejected.
func (e *Elector) Run(ctx context.Context, task func(context.Context) error) error {
	if task == nil {
		return errors.New("master task is required")
	}
	if !e.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	defer e.running.Store(false)

	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return fmt.Errorf("generate master token: %w", err)
	}
	token := e.config.Identity + ":" + hex.EncodeToString(random)
	for {
		if ctx.Err() != nil {
			return nil
		}
		started := time.Now()
		opCtx, cancel := context.WithTimeout(ctx, e.config.OperationTimeout)
		acquired, err := e.backend.Acquire(opCtx, e.config.Key, token, e.config.TTL)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("acquire master lease: %w", err)
		}
		if acquired {
			// Count the TTL from request start, so network latency cannot extend
			// our local view beyond Redis's expiry time.
			return e.runMaster(ctx, token, started.Add(e.config.TTL), task)
		}
		timer := time.NewTimer(e.config.RetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func (e *Elector) runMaster(ctx context.Context, token string, validUntil time.Time, task func(context.Context) error) (result error) {
	defer func() {
		e.isMaster.Store(false)
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.config.OperationTimeout)
		defer cancel()
		if err := e.backend.Release(releaseCtx, e.config.Key, token); err != nil {
			result = errors.Join(result, fmt.Errorf("release master lease: %w", err))
		}
	}()
	if ctx.Err() != nil {
		return nil
	}
	if !time.Now().Before(validUntil) {
		return ErrLeadershipLost
	}

	leaderCtx, cancelTask := context.WithCancel(ctx)
	defer cancelTask()
	done := make(chan error, 1)
	e.isMaster.Store(true)
	go func() {
		done <- task(leaderCtx)
	}()

	ticker := time.NewTicker(e.config.RenewInterval)
	defer ticker.Stop()
	deadline := time.NewTimer(time.Until(validUntil))
	defer deadline.Stop()
	parentDone := ctx.Done()
	for {
		if !time.Now().Before(validUntil) {
			e.isMaster.Store(false)
			cancelTask()
			return errors.Join(ErrLeadershipLost, <-done)
		}
		select {
		case err := <-done:
			return err
		case <-parentDone:
			e.isMaster.Store(false)
			cancelTask()
			parentDone = nil // Continue renewing until the task has drained.
		case <-deadline.C:
			e.isMaster.Store(false)
			cancelTask()
			return errors.Join(ErrLeadershipLost, <-done)
		case <-ticker.C:
			started := time.Now()
			if !started.Before(validUntil) {
				e.isMaster.Store(false)
				cancelTask()
				return errors.Join(ErrLeadershipLost, <-done)
			}
			opDeadline := started.Add(e.config.OperationTimeout)
			if validUntil.Before(opDeadline) {
				opDeadline = validUntil
			}
			// Shutdown cancellation does not interrupt renewal while draining.
			opCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), opDeadline)
			renewed, err := e.backend.Renew(opCtx, e.config.Key, token, e.config.TTL)
			cancel()
			if err != nil || !renewed || !time.Now().Before(validUntil) {
				e.isMaster.Store(false)
				cancelTask()
				if err != nil {
					return errors.Join(ErrLeadershipLost, fmt.Errorf("renew master lease: %w", err), <-done)
				}
				return errors.Join(ErrLeadershipLost, <-done)
			}
			validUntil = started.Add(e.config.TTL)
			deadline.Reset(time.Until(validUntil))
		}
	}
}
