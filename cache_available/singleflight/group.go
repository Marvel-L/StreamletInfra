// Package singleflight 合并同一进程、同一 key 正在进行的回源请求；不同 key 可并行。
package singleflight

import (
	"context"
	"errors"
	"sync"
)

// Group 跟踪正在加载的 key。零值可用，首次使用后不可复制。
type Group[K comparable, V any] struct {
	mu       sync.Mutex     // 只保护在途请求表，不包住耗时的加载。
	inFlight map[K]*call[V] // 每个 key 最多有一位加载者。
}

type call[V any] struct {
	done  chan struct{} // 关闭后，等待者可直接读取结果或错误。
	value V
	err   error
}

// Do 让第一个调用者执行 load，等待者共享这次的值或错误。等待者可单独取消；
// load 使用首个调用者的 ctx。完成后不保留结果，跨批次复用应由外层缓存负责。
func (g *Group[K, V]) Do(ctx context.Context, key K, load func(context.Context) (V, error)) (V, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	g.mu.Lock()
	if c := g.inFlight[key]; c != nil {
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-c.done:
			return c.value, c.err
		}
	}
	if g.inFlight == nil {
		g.inFlight = make(map[K]*call[V])
	}
	c := &call[V]{done: make(chan struct{})}
	g.inFlight[key] = c
	g.mu.Unlock()

	// 即使 load panic 或 Goexit 也释放等待者；不吞掉首个调用者的 panic。
	defer func() {
		g.mu.Lock()
		delete(g.inFlight, key)
		close(c.done)
		g.mu.Unlock()
	}()
	c.err = errAborted
	c.value, c.err = load(ctx)
	return c.value, c.err
}

var errAborted = errors.New("回源函数未正常返回")
