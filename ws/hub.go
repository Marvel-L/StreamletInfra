package ws

import (
	"context"
	"sync"
)

// Hub 按名称管理连接，不启动全局后台任务。零值可用，首次使用后不可复制。
type Hub struct {
	mu     sync.Mutex
	closed bool
	conns  map[string]*Conn
}

// NewHub 创建独立的连接管理器。
func NewHub() *Hub {
	return &Hub{}
}

// Establish 等待首次拨号、鉴权和订阅恢复成功；首次失败直接返回错误。
// 成功后由 ctx 控制整个连接生命周期，后续断线自动重试。
func (h *Hub) Establish(ctx context.Context, cfg Config) (*Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	connCtx, cancel := context.WithCancel(ctx)
	c := &Conn{
		cfg: cfg, ctx: connCtx, cancel: cancel,
		ready: make(chan error, 1), done: make(chan struct{}),
		status: StatusConnecting, subscriptions: make(map[string]subscription),
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		cancel()
		return nil, ErrClosed
	}
	if h.conns[cfg.Name] != nil {
		h.mu.Unlock()
		cancel()
		return nil, ErrDuplicateName
	}
	if h.conns == nil {
		h.conns = make(map[string]*Conn)
	}
	h.conns[cfg.Name] = c
	h.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			c.setSession(nil, StatusClosed)
			h.mu.Lock()
			delete(h.conns, cfg.Name)
			h.mu.Unlock()
			close(c.done)
		}()
		c.run()
	}()
	if err := <-c.ready; err != nil {
		<-c.done
		return nil, err
	}
	return c, nil
}

// Get 获取当前管理的逻辑连接；断线重试期间仍可获取。
func (h *Hub) Get(name string) (*Conn, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.conns[name]
	return c, ok
}

// CloseAll 关闭指定模块的连接并等待其后台任务退出，Hub 仍可使用。
// 应从业务主流程调用，不要在被关闭连接的回调中等待自身退出。
func (h *Hub) CloseAll(module string) {
	h.mu.Lock()
	var conns []*Conn
	for _, c := range h.conns {
		if c.cfg.Module == module {
			conns = append(conns, c)
		}
	}
	h.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	for _, c := range conns {
		<-c.Done()
	}
}

// Close 停止接收新连接，关闭全部连接并等待后台任务退出。可重复调用。
// 回调中应调用 Conn.Close；Hub.Close 由业务主流程调用。
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed = true
	conns := make([]*Conn, 0, len(h.conns))
	for _, c := range h.conns {
		conns = append(conns, c)
	}
	h.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	for _, c := range conns {
		<-c.Done()
	}
}
