package masterelection

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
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

// RedisBackend stores leases in Redis using SET NX and ownership-checking Lua.
// The caller owns the client and must close it after all electors have stopped.
type RedisBackend struct {
	client redis.UniversalClient
}

// NewRedisBackend wraps a non-nil Redis client, including cluster clients.
// Configure ContextTimeoutEnabled so command I/O observes operation deadlines.
func NewRedisBackend(client redis.UniversalClient) *RedisBackend {
	return &RedisBackend{client: client}
}

// Acquire atomically creates a lease if the key does not exist.
func (b *RedisBackend) Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	return b.client.SetNX(ctx, key, token, ttl).Result()
}

// Renew extends the lease only when token still matches its owner.
func (b *RedisBackend) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	result, err := renewScript.Run(ctx, b.client, []string{key}, token, ttl.Milliseconds()).Int64()
	return result == 1, err
}

// Release deletes only the lease owned by token. A missing or replaced lease
// is a successful no-op.
func (b *RedisBackend) Release(ctx context.Context, key, token string) error {
	return releaseScript.Run(ctx, b.client, []string{key}, token).Err()
}
