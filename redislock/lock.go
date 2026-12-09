// Package redislock 演示单个 Redis 实例上的加锁、续约与解锁。
package redislock

import (
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed unlock.lua
var unlockLua string

//go:embed renew.lua
var renewLua string

var (
	renewScript  = redis.NewScript(renewLua)
	unlockScript = redis.NewScript(unlockLua)
	ErrBusy      = errors.New("锁已被占用")
	ErrNotHeld   = errors.New("当前已不持有这把锁")
)

// Lock 记录一次成功的加锁，而不是某个可重复使用的客户端身份。
type Lock struct {
	client *redis.Client // 与加锁时使用同一个 Redis 实例。
	key    string        // 竞争同一资源的调用者使用相同的键。
	token  string        // 标识本次加锁，用于续约、解锁时校验归属。
	ttl    time.Duration // 每次续约都重置为加锁时的有效期。
}

// TryLock 只尝试一次。锁已被占用时返回 ErrBusy，Redis 错误原样返回。
func TryLock(ctx context.Context, client *redis.Client, key string, ttl time.Duration) (*Lock, error) {
	if ttl <= 0 {
		return nil, errors.New("锁的有效期必须大于零")
	}

	// Redis 的有效期精确到毫秒；加锁和续约统一使用同一个值。
	ttl = max(time.Millisecond, ttl.Truncate(time.Millisecond))
	// 每次生成新凭证；一条 SET 命令同时完成“不存在才写入”和“设置过期时间”。
	token := rand.Text()
	ok, err := client.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrBusy
	}
	return &Lock{client: client, key: key, token: token, ttl: ttl}, nil
}

// Renew 续约一次：凭证匹配才重置有效期；不会重新获取已过期的锁。
func (l *Lock) Renew(ctx context.Context) error {
	ok, err := renewScript.Run(ctx, l.client, []string{l.key}, l.token, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if ok == 0 {
		return ErrNotHeld
	}
	return nil
}

// KeepAlive 每隔有效期的三分之一续约一次，阻塞到 ctx 取消或首次续约失败。
// 长任务可在单独的 goroutine 调用；续约失败时应通知业务停止，业务结束时应取消 ctx。
func (l *Lock) KeepAlive(ctx context.Context) error {
	ticker := time.NewTicker(l.ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := l.Renew(ctx); err != nil {
				return err
			}
		}
	}
}

// Unlock 只释放本次拿到的锁；锁已过期、已释放或已换主人时返回 ErrNotHeld。
func (l *Lock) Unlock(ctx context.Context) error {
	deleted, err := unlockScript.Run(ctx, l.client, []string{l.key}, l.token).Int64()
	if err != nil {
		return err
	}
	if deleted == 0 {
		return ErrNotHeld
	}
	return nil
}
