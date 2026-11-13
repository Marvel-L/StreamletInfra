package masterelection

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type stubBackend struct {
	acquire func(context.Context, string, string, time.Duration) (bool, error)
	renew   func(context.Context, string, string, time.Duration) (bool, error)
	release func(context.Context, string, string) error
}

func (b *stubBackend) Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	if b.acquire != nil {
		return b.acquire(ctx, key, token, ttl)
	}
	return true, nil
}

func (b *stubBackend) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	if b.renew != nil {
		return b.renew(ctx, key, token, ttl)
	}
	return true, nil
}

func (b *stubBackend) Release(ctx context.Context, key, token string) error {
	if b.release != nil {
		return b.release(ctx, key, token)
	}
	return nil
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for election event")
		var zero T
		return zero
	}
}

func TestElectorsHandoffAfterTaskDrains(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	redisBackend := NewRedisBackend(client)
	renewed := make(chan struct{}, 10)
	backend := &stubBackend{
		acquire: redisBackend.Acquire,
		renew: func(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
			ok, err := redisBackend.Renew(ctx, key, token, ttl)
			select {
			case renewed <- struct{}{}:
			default:
			}
			return ok, err
		},
		release: redisBackend.Release,
	}
	config := Config{Key: "handoff", TTL: 2 * time.Second, RenewInterval: 20 * time.Millisecond,
		RetryInterval: 10 * time.Millisecond, OperationTimeout: 100 * time.Millisecond}
	first, err := New(backend, config)
	if err != nil {
		t.Fatal(err)
	}
	competed := make(chan struct{}, 1)
	second, err := New(&stubBackend{
		acquire: func(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
			ok, err := redisBackend.Acquire(ctx, key, token, ttl)
			if !ok && err == nil {
				select {
				case competed <- struct{}{}:
				default:
				}
			}
			return ok, err
		},
		renew: redisBackend.Renew, release: redisBackend.Release,
	}, config)
	if err != nil {
		t.Fatal(err)
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()
	started := make(chan struct{})
	canceled := make(chan struct{})
	drained := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- first.Run(firstCtx, func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-drained
			return nil
		})
	}()
	await(t, started)
	secondStarted := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- second.Run(secondCtx, func(ctx context.Context) error {
			close(secondStarted)
			<-ctx.Done()
			return nil
		})
	}()
	await(t, competed)
	if !first.IsMaster() || second.IsMaster() {
		t.Fatal("contenders did not agree on the master")
	}

	cancelFirst()
	await(t, canceled)
	// Observe renewals after cancellation, while the callback is still draining.
	await(t, renewed)
	await(t, renewed)
	if first.IsMaster() || !server.Exists(config.Key) {
		t.Fatal("shutdown should clear local status but hold the lease while draining")
	}
	select {
	case <-secondStarted:
		t.Fatal("second master started before first task drained")
	case err := <-firstDone:
		t.Fatalf("first Run returned before task drained: %v", err)
	default:
	}
	close(drained)
	if err := await(t, firstDone); err != nil {
		t.Fatal(err)
	}
	await(t, secondStarted)
	cancelSecond()
	if err := await(t, secondDone); err != nil {
		t.Fatal(err)
	}
	if server.Exists(config.Key) {
		t.Fatal("lease was not released after both tasks stopped")
	}
}

func TestRenewFailureCancelsTask(t *testing.T) {
	unavailable := errors.New("backend unavailable")
	tests := []struct {
		name  string
		renew func(context.Context, string, string, time.Duration) (bool, error)
		cause error
	}{
		{"ownership lost", func(context.Context, string, string, time.Duration) (bool, error) {
			return false, nil
		}, nil},
		{"backend error", func(context.Context, string, string, time.Duration) (bool, error) {
			return false, unavailable
		}, unavailable},
		{"operation timeout", func(ctx context.Context, _ string, _ string, _ time.Duration) (bool, error) {
			<-ctx.Done()
			return false, ctx.Err()
		}, context.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stopped := make(chan struct{})
			backend := &stubBackend{renew: test.renew, release: func(context.Context, string, string) error {
				select {
				case <-stopped:
					return nil
				default:
					return errors.New("released before task stopped")
				}
			}}
			elector, err := New(backend, Config{Key: "failure", TTL: time.Second,
				RenewInterval: 10 * time.Millisecond, OperationTimeout: 30 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				result <- elector.Run(context.Background(), func(ctx context.Context) error {
					<-ctx.Done()
					if elector.IsMaster() {
						return errors.New("master status remained true after renewal failure")
					}
					close(stopped)
					return nil
				})
			}()
			err = await(t, result)
			if !errors.Is(err, ErrLeadershipLost) {
				t.Fatalf("result = %v, want ErrLeadershipLost", err)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Fatalf("result = %v, want cause %v", err, test.cause)
			}
		})
	}
}

func TestSlowAcquireCannotStartExpiredTask(t *testing.T) {
	released := false
	backend := &stubBackend{
		acquire: func(context.Context, string, string, time.Duration) (bool, error) {
			// Simulate an uncooperative backend returning a late response.
			<-time.After(40 * time.Millisecond)
			return true, nil
		},
		release: func(context.Context, string, string) error {
			released = true
			return nil
		},
	}
	elector, err := New(backend, Config{Key: "expired", TTL: 20 * time.Millisecond,
		RenewInterval: 5 * time.Millisecond, OperationTimeout: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	err = elector.Run(context.Background(), func(context.Context) error {
		t.Error("task started with an expired lease")
		return nil
	})
	if !errors.Is(err, ErrLeadershipLost) || !released || elector.IsMaster() {
		t.Fatalf("expired acquire: error = %v, released = %v, master = %v", err, released, elector.IsMaster())
	}
}

func TestCanceledFollowerAndConcurrentRun(t *testing.T) {
	attempted := make(chan struct{}, 1)
	backend := &stubBackend{acquire: func(context.Context, string, string, time.Duration) (bool, error) {
		attempted <- struct{}{}
		return false, nil
	}}
	elector, err := New(backend, Config{Key: "follower", RetryInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	task := func(context.Context) error {
		t.Error("follower executed master task")
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- elector.Run(ctx, task) }()
	await(t, attempted)
	if err := elector.Run(ctx, task); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("concurrent Run = %v", err)
	}
	cancel()
	if err := await(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestTaskErrorsReleaseErrorsAndFreshTokens(t *testing.T) {
	taskErr := errors.New("task failed")
	releaseErr := errors.New("release failed")
	var tokens []string
	backend := &stubBackend{
		acquire: func(_ context.Context, _ string, token string, _ time.Duration) (bool, error) {
			tokens = append(tokens, token)
			return true, nil
		},
		release: func(context.Context, string, string) error { return releaseErr },
	}
	elector, err := New(backend, Config{Key: "errors", Identity: "same-instance"})
	if err != nil {
		t.Fatal(err)
	}
	// Exercise status reads concurrently with every transition.
	readerCtx, stopReader := context.WithCancel(context.Background())
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for readerCtx.Err() == nil {
			_ = elector.IsMaster()
		}
	}()
	defer func() {
		stopReader()
		readers.Wait()
	}()
	for range 2 {
		err := elector.Run(context.Background(), func(context.Context) error { return taskErr })
		if !errors.Is(err, taskErr) || !errors.Is(err, releaseErr) || elector.IsMaster() {
			t.Fatalf("error propagation: %v, master = %v", err, elector.IsMaster())
		}
	}
	if tokens[0] == tokens[1] {
		t.Fatal("new Run reused an old ownership token")
	}
}

func TestAcquireErrorAndConfigValidation(t *testing.T) {
	acquireErr := errors.New("acquire failed")
	elector, err := New(&stubBackend{acquire: func(context.Context, string, string, time.Duration) (bool, error) {
		return false, acquireErr
	}}, Config{Key: "error"})
	if err != nil {
		t.Fatal(err)
	}
	if err := elector.Run(context.Background(), func(context.Context) error {
		t.Error("task started after acquire error")
		return nil
	}); !errors.Is(err, acquireErr) {
		t.Fatalf("acquire error = %v", err)
	}
	for _, config := range []Config{
		{}, {Key: "negative", TTL: -time.Second},
		{Key: "unsafe", TTL: time.Second, RenewInterval: 800 * time.Millisecond, OperationTimeout: 200 * time.Millisecond},
	} {
		if _, err := New(&stubBackend{}, config); err == nil {
			t.Fatalf("accepted invalid config: %+v", config)
		}
	}
	if _, err := New(nil, Config{Key: "nil"}); err == nil {
		t.Fatal("accepted nil backend")
	}
	if err := elector.Run(context.Background(), nil); err == nil {
		t.Fatal("accepted nil task")
	}
}
