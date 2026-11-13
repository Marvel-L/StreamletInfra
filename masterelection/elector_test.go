package masterelection

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func testClient(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return server, client
}

func TestCompetitionRenewalAndTakeover(t *testing.T) {
	server, client := testClient(t)
	first, err := New(client, "master")
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(client, "master")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := first.tryLock(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if err := second.tryLock(ctx, "second"); err != nil {
		t.Fatal(err)
	}
	if !first.IsMaster() || second.IsMaster() {
		t.Fatal("only the first contender should become master")
	}
	server.FastForward(10 * time.Second)
	if err := first.tryLock(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if server.TTL("master") != leaseTTL {
		t.Fatal("master did not renew its lease")
	}
	server.FastForward(leaseTTL)
	if err := second.tryLock(ctx, "second"); err != nil {
		t.Fatal(err)
	}
	if err := first.tryLock(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if first.IsMaster() || !second.IsMaster() {
		t.Fatal("stale master did not lose ownership after takeover")
	}
	if err := releaseScript.Run(ctx, client, []string{"master"}, "first").Err(); err != nil {
		t.Fatal(err)
	}
	if owner, err := server.Get("master"); err != nil || owner != "second" {
		t.Fatalf("stale release changed the new owner: %q, %v", owner, err)
	}
	if err := releaseScript.Run(ctx, client, []string{"master"}, "second").Err(); err != nil {
		t.Fatal(err)
	}
	if server.Exists("master") {
		t.Fatal("owner did not release the lease")
	}
}

func TestRedisFailureAndLocalExpiryClearMasterStatus(t *testing.T) {
	server, client := testClient(t)
	elector, err := New(client, "failure")
	if err != nil {
		t.Fatal(err)
	}
	if err := elector.tryLock(context.Background(), "owner"); err != nil {
		t.Fatal(err)
	}
	expired := time.Now().Add(-time.Second)
	elector.until.Store(&expired)
	if elector.IsMaster() {
		t.Fatal("local expiry still reports master")
	}
	server.FastForward(leaseTTL)
	if err := elector.tryLock(context.Background(), "owner"); err != nil {
		t.Fatal(err)
	}
	server.SetError("ERR unavailable")
	if err := elector.tryLock(context.Background(), "owner"); err == nil || elector.IsMaster() {
		t.Fatalf("renewal failure: error = %v, master = %v", err, elector.IsMaster())
	}
}

func TestRunCancellationAndConcurrentRun(t *testing.T) {
	server, client := testClient(t)
	elector, err := New(client, "run")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- elector.Run(ctx) }()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !elector.IsMaster() {
		select {
		case err := <-done:
			t.Fatalf("election exited before acquiring: %v", err)
		case <-deadline.C:
			t.Fatal("election did not acquire the lease")
		case <-ticker.C:
		}
	}
	if err := elector.Run(ctx); err == nil {
		t.Fatal("accepted concurrent Run")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-deadline.C:
		t.Fatal("Run did not stop after cancellation")
	}
	if elector.IsMaster() || server.Exists("run") {
		t.Fatal("shutdown did not clear status and release the lease")
	}
}

func TestInvalidArgumentsAndCanceledOperation(t *testing.T) {
	_, client := testClient(t)
	if _, err := New(nil, "key"); err == nil {
		t.Fatal("accepted nil Redis client")
	}
	if _, err := New(client, ""); err == nil {
		t.Fatal("accepted empty election key")
	}
	elector, err := New(client, "canceled")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := elector.tryLock(ctx, "owner"); !errors.Is(err, context.Canceled) || elector.IsMaster() {
		t.Fatalf("canceled operation: %v, master = %v", err, elector.IsMaster())
	}
}
