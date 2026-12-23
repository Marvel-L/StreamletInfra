// Package ws 管理 WebSocket 连接、鉴权、心跳、请求响应与断线恢复。
package ws

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"time"

	"github.com/coder/websocket"
)

var (
	ErrClosed        = errors.New("ws: connection or hub is closed")
	ErrDisconnected  = errors.New("ws: connection is disconnected")
	ErrDuplicateName = errors.New("ws: connection name already exists")
	ErrBackpressure  = errors.New("ws: message handler queue is full")

	errReconnect = errors.New("ws: reconnect requested")
)

// Keepalive 定期运行自定义心跳或凭据续期；失败后关闭本轮连接并重连。
type Keepalive struct {
	Interval time.Duration
	Handler  func(context.Context, *Conn) error
}

// Config 描述一条逻辑连接。回调应响应 ctx 取消；不同账户的可变状态应独立创建。
type Config struct {
	Name   string // 在同一个 Hub 中唯一；重连时保持不变。
	Module string // 可选，便于按模块关闭连接。
	URL    string

	// Prepare 在每次拨号前执行，可申请 listen key 并返回本轮 URL。
	// 设置 Prepare 时允许 URL 为空。
	Prepare func(context.Context, *Conn) (string, error)
	// Login 在读循环启动后执行，可以通过 Request 等待鉴权响应。
	Login func(context.Context, *Conn) error
	// OnMessage 串行处理消息，与读循环分离；匹配请求响应的消息也会传入。
	OnMessage func(context.Context, *Conn, []byte)
	// OnError 报告建连、鉴权、读写和心跳错误，不报告主动关闭或主动重连。
	OnError   func(context.Context, *Conn, error)
	Keepalive []Keepalive

	// DialOptions 支持 HTTPClient（代理、TLS）、请求头和压缩配置。
	// HTTPClient 由调用方管理，使用期间不要修改。
	DialOptions *websocket.DialOptions

	ConnectTimeout    time.Duration // 默认 10 秒，覆盖 Prepare、拨号和 Login。
	WriteTimeout      time.Duration // 默认 10 秒。
	RetryInterval     time.Duration // 断线后重试间隔，默认 3 秒。
	ReconnectInterval time.Duration // 定期重建连接；零表示不启用，无新旧连接重叠。
	PingInterval      time.Duration // 默认 30 秒；负数关闭协议级 Ping。
	PingTimeout       time.Duration // 默认 10 秒。
	ReadLimit         int64         // 单条消息上限，默认 1 MiB。
	MessageBuffer     int           // 回调队列长度，默认 64；满时断线并重连。
}

func (cfg Config) normalize() (Config, error) {
	if cfg.Name == "" {
		return cfg, errors.New("ws: name is required")
	}
	if cfg.Prepare == nil {
		if err := validateURL(cfg.URL); err != nil {
			return cfg, err
		}
	}
	if cfg.ConnectTimeout < 0 || cfg.WriteTimeout < 0 || cfg.RetryInterval < 0 ||
		cfg.ReconnectInterval < 0 || cfg.PingTimeout < 0 ||
		cfg.ReadLimit < 0 || cfg.MessageBuffer < 0 {
		return cfg, errors.New("ws: invalid timeout, interval or buffer size")
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.RetryInterval == 0 {
		cfg.RetryInterval = 3 * time.Second
	}
	if cfg.PingInterval == 0 {
		cfg.PingInterval = 30 * time.Second
	}
	if cfg.PingTimeout == 0 {
		cfg.PingTimeout = 10 * time.Second
	}
	if cfg.ReadLimit == 0 {
		cfg.ReadLimit = 1 << 20
	}
	if cfg.MessageBuffer == 0 {
		cfg.MessageBuffer = 64
	}
	cfg.Keepalive = slices.Clone(cfg.Keepalive)
	for _, keepalive := range cfg.Keepalive {
		if keepalive.Interval <= 0 || keepalive.Handler == nil {
			return cfg, errors.New("ws: keepalive requires a positive interval and handler")
		}
	}
	if cfg.DialOptions != nil {
		options := *cfg.DialOptions
		options.HTTPHeader = options.HTTPHeader.Clone()
		options.Subprotocols = slices.Clone(options.Subprotocols)
		cfg.DialOptions = &options
	}
	return cfg, nil
}

func validateURL(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" ||
		(u.Scheme != "ws" && u.Scheme != "wss" && u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("ws: invalid websocket URL")
	}
	return nil
}
