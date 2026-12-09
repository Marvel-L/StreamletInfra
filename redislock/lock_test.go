package redislock

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestLockLifecycle(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	const key, ttl = "lock:order:42", 5 * time.Second

	// A 拿到锁后，B 竞争同一个键应当失败。
	a, err := TryLock(ctx, client, key, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := TryLock(ctx, client, key, ttl); !errors.Is(err, ErrBusy) {
		t.Fatalf("锁被占用时应返回 ErrBusy，实际：%v", err)
	}

	// 时间接近到期时，A 可以把剩余有效期重置为最初的 5 秒。
	server.FastForward(4 * time.Second)
	if err := a.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if got := server.TTL(key); got != ttl {
		t.Fatalf("续约后的剩余有效期为 %v，期望 %v", got, ttl)
	}

	// 此后不再续约：锁到期，旧持有者不能靠续约重新获得锁。
	server.FastForward(ttl)
	if err := a.Renew(ctx); !errors.Is(err, ErrNotHeld) || server.Exists(key) {
		t.Fatalf("已过期的锁不应被续约或重建：%v", err)
	}
	b, err := TryLock(ctx, client, key, ttl)
	if err != nil {
		t.Fatal(err)
	}
	// B 的锁已用去一秒：A 再续约，也不能把 B 的有效期改回五秒。
	server.FastForward(time.Second)
	if err := a.Renew(ctx); !errors.Is(err, ErrNotHeld) || server.TTL(key) != ttl-time.Second {
		t.Fatalf("旧持有者不应能给新持有者续约：%v", err)
	}
	if err := a.Unlock(ctx); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("旧持有者不应能解锁，实际：%v", err)
	}

	// B 仍能用自己的凭证释放锁，说明 A 没有误删它。
	if err := b.Unlock(ctx); err != nil {
		t.Fatalf("新持有者解锁失败：%v", err)
	}
	if server.Exists(key) {
		t.Fatal("正常解锁后键应当不存在")
	}
	if err := b.Unlock(ctx); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("重复解锁应返回 ErrNotHeld，实际：%v", err)
	}
}

func TestKeepAlive(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	const key, ttl = "lock:task", 90 * time.Millisecond
	lock, err := TryLock(ctx, client, key, ttl)
	if err != nil {
		t.Fatal(err)
	}

	// 把模拟时间向前拨，观察后台续约是否把剩余时间补回完整 TTL。
	server.FastForward(ttl / 2)
	done := make(chan error, 1)
	go func() { done <- lock.KeepAlive(ctx) }()
	for server.TTL(key) != ttl {
		select {
		case err := <-done:
			t.Fatalf("续约循环意外退出：%v", err)
		case <-time.After(time.Millisecond):
		}
	}

	// 业务完成后：先停止续约并等待退出，再用未取消的上下文解锁。
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("应因取消而停止续约，实际：%v", err)
	}
	if err := lock.Unlock(context.Background()); err != nil {
		t.Fatal(err)
	}

	// 锁已释放：续约循环应立即在下一次续约失败时退出，而不是继续重试。
	wait, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := lock.KeepAlive(wait); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("锁丢失后应退出续约循环，实际：%v", err)
	}
}
