// Package preload 把字典的加载移到启动阶段和定时任务，业务查询只读本地快照。
package preload

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Cache 保存最近一次加载成功的字典。构造后使用指针，不要复制。
type Cache[K comparable, V any] struct {
	load func(context.Context) (map[K]V, error) // 一次加载完整字典。
	mu   sync.RWMutex                           // 只保护快照的读取和替换，不包住回源。
	data map[K]V                                // 发布后只读。
}

// New 同步预热，首次加载失败则返回错误。load 必须返回独立且不再修改的快照；
// 若 V 含指针、切片等引用，读取方也应将其视为只读。空 map 是合法的空字典，nil 不是。
func New[K comparable, V any](ctx context.Context, load func(context.Context) (map[K]V, error)) (*Cache[K, V], error) {
	if load == nil {
		return nil, errors.New("字典加载函数不能为空")
	}
	c := &Cache[K, V]{load: load}
	if err := c.refresh(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// Get 只查当前快照，未命中时返回 false，不调用下游。
func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.data[key]
	return v, ok
}

// Run 阻塞执行周期刷新，每个 Cache 只启动一个 Run。刷新失败保留旧快照，
// 可通过 onError 观察错误；下一次时钟到点再刷新。取消 ctx 后返回 ctx.Err()。
func (c *Cache[K, V]) Run(ctx context.Context, interval time.Duration, onError func(error)) error {
	if interval <= 0 {
		return errors.New("刷新间隔必须大于零")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := c.refresh(ctx); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}

func (c *Cache[K, V]) refresh(ctx context.Context) error {
	next, err := c.load(ctx)
	if err != nil {
		return err
	}
	if next == nil {
		return errors.New("字典加载返回 nil，未替换快照")
	}
	c.mu.Lock()
	c.data = next
	c.mu.Unlock()
	return nil
}
