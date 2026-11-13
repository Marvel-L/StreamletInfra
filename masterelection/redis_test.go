package masterelection

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisLeaseOwnershipAndExpiry(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	backend := NewRedisBackend(client)
	ctx := context.Background()
	const key = "test:master"
	ttl := 2 * time.Second

	if ok, err := backend.Acquire(ctx, key, "old", ttl); !ok || err != nil {
		t.Fatalf("first acquire = %v, %v", ok, err)
	}
	if ok, err := backend.Acquire(ctx, key, "new", ttl); ok || err != nil {
		t.Fatalf("competing acquire = %v, %v", ok, err)
	}
	server.FastForward(time.Second)
	if ok, err := backend.Renew(ctx, key, "old", ttl); !ok || err != nil {
		t.Fatalf("owner renewal = %v, %v", ok, err)
	}
	if got := server.TTL(key); got != ttl {
		t.Fatalf("renewed TTL = %v, want %v", got, ttl)
	}
	if ok, err := backend.Renew(ctx, key, "new", ttl); ok || err != nil {
		t.Fatalf("non-owner renewal = %v, %v", ok, err)
	}
	server.FastForward(ttl)
	if server.Exists(key) {
		t.Fatal("lease did not expire")
	}
	if ok, err := backend.Acquire(ctx, key, "new", ttl); !ok || err != nil {
		t.Fatalf("takeover = %v, %v", ok, err)
	}
	if ok, err := backend.Renew(ctx, key, "old", ttl); ok || err != nil {
		t.Fatalf("stale renewal = %v, %v", ok, err)
	}
	if err := backend.Release(ctx, key, "old"); err != nil {
		t.Fatal(err)
	}
	if got, err := server.Get(key); err != nil || got != "new" {
		t.Fatalf("stale release changed new lease: value = %q, error = %v", got, err)
	}
	if err := backend.Release(ctx, key, "new"); err != nil {
		t.Fatal(err)
	}
	if server.Exists(key) {
		t.Fatal("owner release did not delete lease")
	}
	if err := backend.Release(ctx, key, "new"); err != nil {
		t.Fatalf("repeated release = %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := backend.Acquire(canceled, key, "canceled", ttl); err == nil {
		t.Fatal("canceled acquire succeeded")
	}
}
