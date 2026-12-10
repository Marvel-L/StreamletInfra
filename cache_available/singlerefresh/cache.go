// Package singlerefresh 为一个有有效期的值（如租户 token）提供进程内的互斥刷新。
package singlerefresh

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Cache 保存一份共享值。不同应用或凭据应各用一个实例；零值可用，使用后不可复制。
type Cache[T any] struct {
	mu         sync.Mutex    // 保护缓存和刷新资格，网络请求在锁外执行。
	value      T             // 最近一次成功取得的值。
	expiresAt  time.Time     // 本地可复用截止时间，可早于服务端失效时间。
	refreshing chan struct{} // 非 nil 表示已有刷新者；关闭表示状态有变化。
}

// Get 在有效期内直接读缓存，过期后选出一个调用者执行 load。等待者被唤醒后重新
// 检查状态：成功则读新值，失败则可接手刷新。load 应遵守 ctx 并返回未来的截止时间。
func (c *Cache[T]) Get(ctx context.Context, load func(context.Context) (T, time.Time, error)) (T, error) {
	var zero T
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		c.mu.Lock()
		if time.Now().Before(c.expiresAt) {
			v := c.value
			c.mu.Unlock()
			return v, nil
		}
		if done := c.refreshing; done != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-done:
				continue
			}
		}
		c.refreshing = make(chan struct{})
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			close(c.refreshing)
			c.refreshing = nil
			c.mu.Unlock()
		}()

		v, until, err := load(ctx)
		if err != nil {
			return zero, err
		}
		if !until.After(time.Now()) {
			return zero, errors.New("刷新结果的有效期已结束")
		}
		c.mu.Lock()
		c.value, c.expiresAt = v, until
		c.mu.Unlock()
		return v, nil
	}
}
