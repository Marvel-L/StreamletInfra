package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Status 表示逻辑连接所处的阶段。
type Status string

const (
	StatusConnecting   Status = "connecting"
	StatusConnected    Status = "connected" // 已拨号，鉴权尚未完成。
	StatusReady        Status = "ready"     // 已鉴权并恢复订阅。
	StatusDisconnected Status = "disconnected"
	StatusClosed       Status = "closed"
)

// Conn 是一条逻辑连接；每次重连会创建独立 session，名称与订阅保持不变。
// 不可复制。Close 请求停止，Done 用于等待所有后台任务退出。
type Conn struct {
	cfg    Config
	ctx    context.Context
	cancel context.CancelFunc
	ready  chan error
	done   chan struct{}

	mu     sync.RWMutex
	status Status
	active *session

	subMu         sync.Mutex
	subscriptions map[string]subscription
}

type subscription struct {
	data []byte
	sent *session
}

type session struct {
	ctx    context.Context
	cancel context.CancelFunc
	socket *websocket.Conn
	failed chan error
	queue  chan []byte
	wg     sync.WaitGroup

	requestMu sync.Mutex
	requests  map[*request]struct{}
}

type request struct {
	match  func([]byte) bool
	result chan []byte
}

// Name 返回 Hub 中稳定的连接名称。
func (c *Conn) Name() string { return c.cfg.Name }

// Status 返回当前连接阶段。
func (c *Conn) Status() Status {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status
}

// Close 请求关闭连接，不等待，因此也可从回调中调用。
func (c *Conn) Close() { c.cancel() }

// Done 在连接及全部回调退出后关闭。
func (c *Conn) Done() <-chan struct{} { return c.done }

// ForceReconnect 结束当前 session，重新拨号和鉴权；已关闭的连接不会恢复。
func (c *Conn) ForceReconnect() {
	c.mu.RLock()
	s := c.active
	c.mu.RUnlock()
	if s != nil {
		s.fail(errReconnect)
	}
}

func (c *Conn) setSession(s *session, status Status) {
	c.mu.Lock()
	c.active, c.status = s, status
	c.mu.Unlock()
}

func (c *Conn) current() (*session, error) {
	if c.ctx.Err() != nil {
		return nil, ErrClosed
	}
	c.mu.RLock()
	s := c.active
	c.mu.RUnlock()
	if s == nil || s.ctx.Err() != nil {
		return nil, ErrDisconnected
	}
	return s, nil
}

func (c *Conn) run() {
	first := true
	for {
		s, err := c.open()
		if err == nil {
			if first {
				c.ready <- nil
				first = false
			}
			var timer *time.Timer
			var scheduled <-chan time.Time
			if c.cfg.ReconnectInterval > 0 {
				timer = time.NewTimer(c.cfg.ReconnectInterval)
				scheduled = timer.C
			}
			select {
			case err = <-s.failed:
			case <-scheduled:
				err = errReconnect
			case <-c.ctx.Done():
				err = c.ctx.Err()
			}
			if timer != nil {
				timer.Stop()
			}
			c.stopSession(s)
		}
		if first {
			c.ready <- err
		}
		if c.ctx.Err() != nil {
			return
		}
		if !errors.Is(err, errReconnect) && c.cfg.OnError != nil {
			c.cfg.OnError(c.ctx, c, err)
		}
		if first {
			return
		}
		timer := time.NewTimer(c.cfg.RetryInterval)
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (c *Conn) open() (*session, error) {
	c.setSession(nil, StatusConnecting)
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.ConnectTimeout)
	defer cancel()
	rawURL := c.cfg.URL
	if c.cfg.Prepare != nil {
		var err error
		rawURL, err = c.cfg.Prepare(ctx, c)
		if err != nil {
			c.setSession(nil, StatusDisconnected)
			return nil, fmt.Errorf("ws: prepare: %w", err)
		}
	}
	if err := validateURL(rawURL); err != nil {
		c.setSession(nil, StatusDisconnected)
		return nil, err
	}
	socket, _, err := websocket.Dial(ctx, rawURL, c.cfg.DialOptions)
	if err != nil {
		c.setSession(nil, StatusDisconnected)
		return nil, fmt.Errorf("ws: dial: %w", err)
	}
	socket.SetReadLimit(c.cfg.ReadLimit)
	sessionCtx, sessionCancel := context.WithCancel(c.ctx)
	s := &session{
		ctx: sessionCtx, cancel: sessionCancel, socket: socket,
		failed: make(chan error, 1), queue: make(chan []byte, c.cfg.MessageBuffer),
		requests: make(map[*request]struct{}),
	}
	// 读循环失败时也取消正在等待的 Login。
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	c.setSession(s, StatusConnected)
	s.wg.Go(func() { c.read(s) })
	if c.cfg.OnMessage != nil {
		s.wg.Go(func() {
			for {
				select {
				case <-s.ctx.Done():
					return
				case data := <-s.queue:
					if s.ctx.Err() != nil {
						return
					}
					c.cfg.OnMessage(s.ctx, c, data)
				}
			}
		})
	}
	if c.cfg.Login != nil {
		err = c.cfg.Login(ctx, c)
	}
	if err == nil {
		err = c.replay(ctx, s)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		c.stopSession(s)
		return nil, fmt.Errorf("ws: initialize: %w", err)
	}
	c.setSession(s, StatusReady)
	if c.cfg.PingInterval > 0 {
		s.wg.Go(func() {
			c.keepalive(s, c.cfg.PingInterval, func(ctx context.Context) error {
				pingCtx, cancel := context.WithTimeout(ctx, c.cfg.PingTimeout)
				defer cancel()
				return s.socket.Ping(pingCtx)
			})
		})
	}
	for _, keepalive := range c.cfg.Keepalive {
		s.wg.Go(func() {
			c.keepalive(s, keepalive.Interval, func(ctx context.Context) error {
				return keepalive.Handler(ctx, c)
			})
		})
	}
	return s, nil
}

func (s *session) fail(err error) {
	select {
	case s.failed <- err:
	default:
	}
	s.cancel()
}

func (c *Conn) stopSession(s *session) {
	s.cancel()
	// CloseNow 直接关闭网络连接，保证 Read/Ping/Write 退出，不等待关闭握手。
	_ = s.socket.CloseNow()
	s.wg.Wait()
	c.setSession(nil, StatusDisconnected)
}

func (c *Conn) keepalive(s *session, interval time.Duration, handler func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if s.ctx.Err() != nil {
				return
			}
			if err := handler(s.ctx); err != nil {
				s.fail(fmt.Errorf("ws: keepalive: %w", err))
				return
			}
		}
	}
}

func (c *Conn) read(s *session) {
	for {
		_, data, err := s.socket.Read(s.ctx)
		if err != nil {
			s.fail(fmt.Errorf("ws: read: %w", err))
			return
		}
		s.requestMu.Lock()
		for r := range s.requests {
			if r.match(data) {
				r.result <- data // 缓冲为 1，只匹配一次，不会阻塞读循环。
				delete(s.requests, r)
			}
		}
		s.requestMu.Unlock()
		if c.cfg.OnMessage != nil {
			select {
			case s.queue <- data:
			case <-s.ctx.Done():
				return
			default:
				s.fail(ErrBackpressure)
				return
			}
		}
	}
}

// Write 同步发送一条文本消息；离线时返回错误，不缓存待发送消息。
func (c *Conn) Write(ctx context.Context, data []byte) error {
	s, err := c.current()
	if err != nil {
		return err
	}
	return c.write(ctx, s, data)
}

func (c *Conn) write(ctx context.Context, s *session, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.WriteTimeout)
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.ctx.Err() != nil {
		return ErrDisconnected
	}
	if err := s.socket.Write(ctx, websocket.MessageText, data); err != nil {
		s.fail(fmt.Errorf("ws: write: %w", err))
		return err
	}
	return nil
}

// WriteJSON 编码并同步发送一条 JSON 文本消息。
func (c *Conn) WriteJSON(ctx context.Context, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.Write(ctx, data)
}

// Request 先登记匹配条件，再发送文本请求，等待响应、断线或 ctx 取消。
// 调用方通过 ctx 设置超时；match 应快速执行，不得调用 Conn 方法，
// 并使用唯一请求 ID 避免不同请求匹配同一响应。请求不会跨 session 重试。
func (c *Conn) Request(ctx context.Context, data []byte, match func([]byte) bool) ([]byte, error) {
	if data == nil || match == nil {
		return nil, errors.New("ws: request requires data and matcher")
	}
	s, err := c.current()
	if err != nil {
		return nil, err
	}
	r := &request{match: match, result: make(chan []byte, 1)}
	s.requestMu.Lock()
	s.requests[r] = struct{}{}
	s.requestMu.Unlock()
	defer func() {
		s.requestMu.Lock()
		delete(s.requests, r)
		s.requestMu.Unlock()
	}()
	if err := c.write(ctx, s, data); err != nil {
		return nil, err
	}
	select {
	case data := <-r.result:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, ErrDisconnected
	}
}

// Subscribe 发送并按 key 保存订阅；重连且鉴权成功后重发。
// 同一 key 替换旧记录。成功表示本地发送成功，不代表服务端确认订阅。
func (c *Conn) Subscribe(ctx context.Context, key string, payload any) error {
	if key == "" {
		return errors.New("ws: subscription key is required")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	c.subMu.Lock()
	defer c.subMu.Unlock()
	s, err := c.current()
	if err != nil {
		return err
	}
	if err := c.write(ctx, s, data); err != nil {
		return err
	}
	c.subscriptions[key] = subscription{data: data, sent: s}
	return nil
}

// Unsubscribe 先移除 key，再发送取消订阅消息；离线时记录仍会被移除。
// payload 为 nil 时只移除本地记录。
func (c *Conn) Unsubscribe(ctx context.Context, key string, payload any) error {
	var data []byte
	var err error
	if payload != nil {
		data, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	c.subMu.Lock()
	defer c.subMu.Unlock()
	delete(c.subscriptions, key)
	if payload == nil {
		return nil
	}
	return c.Write(ctx, data)
}

func (c *Conn) replay(ctx context.Context, s *session) error {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	for key, sub := range c.subscriptions {
		if sub.sent == s { // Login 中已经发送的订阅不重复发送。
			continue
		}
		if err := c.write(ctx, s, sub.data); err != nil {
			return err
		}
		sub.sent = s
		c.subscriptions[key] = sub
	}
	return nil
}
