package ws

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testServer(t *testing.T, ctx context.Context, handle func(context.Context, *websocket.Conn, int)) string {
	t.Helper()
	var accepted atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer socket.CloseNow()
		stop := context.AfterFunc(ctx, func() { _ = socket.CloseNow() })
		defer stop()
		handle(ctx, socket, int(accepted.Add(1)))
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func echo(ctx context.Context, socket *websocket.Conn, _ int) {
	for {
		kind, data, err := socket.Read(ctx)
		if err != nil {
			return
		}
		if err := socket.Write(ctx, kind, data); err != nil {
			return
		}
	}
}

func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-ctx.Done():
		t.Fatalf("waiting for event: %v", ctx.Err())
		var zero T
		return zero
	}
}

func newTestHub(t *testing.T) *Hub {
	t.Helper()
	hub := NewHub()
	t.Cleanup(hub.Close)
	return hub
}

func TestLoginRequestAndRequestFromHandler(t *testing.T) {
	ctx := testContext(t)
	endpoint := testServer(t, ctx, echo)
	hub := newTestHub(t)
	handlerResult := make(chan error, 1)
	conn, err := hub.Establish(ctx, Config{
		Name: "account", URL: endpoint,
		Login: func(ctx context.Context, c *Conn) error {
			_, err := c.Request(ctx, []byte("auth"), func(data []byte) bool {
				return string(data) == "auth"
			})
			return err
		},
		OnMessage: func(ctx context.Context, c *Conn, data []byte) {
			if string(data) == "trigger" {
				_, err := c.Request(ctx, []byte("from-handler"), func(data []byte) bool {
					return string(data) == "from-handler"
				})
				handlerResult <- err
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if conn.Status() != StatusReady {
		t.Fatalf("status: %s", conn.Status())
	}
	// 服务端收到后立即回复，验证请求登记先于发送。
	for i := range 50 {
		payload := bytes.Repeat([]byte("x"), i+1)
		data, err := conn.Request(ctx, payload, func(data []byte) bool {
			return bytes.Equal(data, payload)
		})
		if err != nil || !bytes.Equal(data, payload) {
			t.Fatalf("request %d: %q, %v", i, data, err)
		}
	}
	if err := conn.Write(ctx, []byte("trigger")); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, ctx, handlerResult); err != nil {
		t.Fatalf("request inside handler: %v", err)
	}
	conn.Close()
	receive(t, ctx, conn.Done())
	if conn.Status() != StatusClosed {
		t.Fatalf("status after close: %s", conn.Status())
	}
	if _, exists := hub.Get(conn.Name()); exists {
		t.Fatal("closed connection retained in hub")
	}
}

func TestRequestTimeoutDoesNotBlockLateResponse(t *testing.T) {
	ctx := testContext(t)
	endpoint := testServer(t, ctx, func(ctx context.Context, socket *websocket.Conn, _ int) {
		for {
			_, data, err := socket.Read(ctx)
			if err != nil {
				return
			}
			if string(data) == "slow" {
				continue
			}
			if err := socket.Write(ctx, websocket.MessageText, []byte("slow")); err != nil {
				return
			}
			if err := socket.Write(ctx, websocket.MessageText, data); err != nil {
				return
			}
		}
	})
	hub := newTestHub(t)
	conn, err := hub.Establish(ctx, Config{Name: "timeout", URL: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = conn.Request(shortCtx, []byte("slow"), func(data []byte) bool {
		return string(data) == "slow"
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
	data, err := conn.Request(ctx, []byte("after"), func(data []byte) bool {
		return string(data) == "after"
	})
	if err != nil || string(data) != "after" {
		t.Fatalf("request after late response: %q, %v", data, err)
	}
}

func TestDisconnectReauthenticatesAndReplaysOnlyActiveSubscriptions(t *testing.T) {
	ctx := testContext(t)
	type event struct {
		session int
		data    string
	}
	events := make(chan event, 32)
	endpoint := testServer(t, ctx, func(ctx context.Context, socket *websocket.Conn, number int) {
		for {
			_, data, err := socket.Read(ctx)
			if err != nil {
				return
			}
			if string(data) == "drop" {
				return
			}
			events <- event{number, string(data)}
			if err := socket.Write(ctx, websocket.MessageText, data); err != nil {
				return
			}
		}
	})
	hub := newTestHub(t)
	var prepared atomic.Int32
	conn, err := hub.Establish(ctx, Config{
		Name: "reconnect", RetryInterval: time.Millisecond,
		Prepare: func(context.Context, *Conn) (string, error) {
			prepared.Add(1)
			return endpoint, nil
		},
		Login: func(ctx context.Context, c *Conn) error {
			_, err := c.Request(ctx, []byte("auth"), func(data []byte) bool {
				return string(data) == "auth"
			})
			if err != nil {
				return err
			}
			// Login 每轮主动发送的订阅不应该再被 replay 重复发送。
			return c.Subscribe(ctx, "login-sub", "login-sub")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b"} {
		if err := conn.Subscribe(ctx, key, key); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.Unsubscribe(ctx, "a", "unsub-a"); err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, []byte("drop")); err != nil {
		t.Fatal(err)
	}
	var second []string
	for {
		e := receive(t, ctx, events)
		if e.session == 2 {
			second = append(second, e.data)
			if e.data == `"b"` {
				break
			}
		}
	}
	if strings.Join(second, ",") != `auth,"login-sub","b"` {
		t.Fatalf("second session messages: %q", second)
	}
	if prepared.Load() != 2 {
		t.Fatalf("prepare count: %d", prepared.Load())
	}
	if current, ok := hub.Get("reconnect"); !ok || current != conn {
		t.Fatal("logical connection changed during reconnect")
	}
}

func TestLoginFailureClosesSocketAndAllowsNameReuse(t *testing.T) {
	ctx := testContext(t)
	serverClosed := make(chan struct{}, 1)
	endpoint := testServer(t, ctx, func(ctx context.Context, socket *websocket.Conn, _ int) {
		echo(ctx, socket, 0)
		serverClosed <- struct{}{}
	})
	hub := newTestHub(t)
	loginErr := errors.New("invalid credentials")
	_, err := hub.Establish(ctx, Config{
		Name: "reuse", URL: endpoint,
		Login: func(ctx context.Context, c *Conn) error {
			_, err := c.Request(ctx, []byte("auth"), func(data []byte) bool {
				return string(data) == "auth"
			})
			if err != nil {
				return err
			}
			return loginErr
		},
	})
	if !errors.Is(err, loginErr) {
		t.Fatalf("login error: %v", err)
	}
	receive(t, ctx, serverClosed)
	if _, ok := hub.Get("reuse"); ok {
		t.Fatal("failed connection retained")
	}
	if _, err := hub.Establish(ctx, Config{Name: "reuse", URL: endpoint}); err != nil {
		t.Fatalf("reuse failed name: %v", err)
	}
}

func TestHubCloseCancelsLoginAndRejectsNewConnections(t *testing.T) {
	ctx := testContext(t)
	endpoint := testServer(t, ctx, echo)
	hub := newTestHub(t)
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := hub.Establish(ctx, Config{
			Name: "pending", URL: endpoint,
			Login: func(ctx context.Context, _ *Conn) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			},
		})
		result <- err
	}()
	receive(t, ctx, started)
	_, err := hub.Establish(ctx, Config{Name: "pending", URL: endpoint})
	if !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("duplicate name: %v", err)
	}
	hub.Close()
	if err := receive(t, ctx, result); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled login: %v", err)
	}
	if _, err := hub.Establish(ctx, Config{Name: "new", URL: endpoint}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed hub: %v", err)
	}
}

func TestHeartbeatScheduledAndForcedReconnect(t *testing.T) {
	for _, mode := range []string{"keepalive", "ping-timeout", "scheduled", "forced"} {
		t.Run(mode, func(t *testing.T) {
			ctx := testContext(t)
			accepted := make(chan int, 16)
			endpoint := testServer(t, ctx, func(ctx context.Context, socket *websocket.Conn, number int) {
				accepted <- number
				if mode == "ping-timeout" {
					// 不运行 Read，模拟服务端不回复协议级 Pong。
					<-ctx.Done()
					return
				}
				echo(ctx, socket, number)
			})
			hub := newTestHub(t)
			cfg := Config{Name: mode, URL: endpoint, RetryInterval: time.Millisecond}
			failures := make(chan error, 16)
			cfg.OnError = func(_ context.Context, _ *Conn, err error) { failures <- err }
			heartbeatErr := errors.New("refresh failed")
			switch mode {
			case "keepalive":
				cfg.Keepalive = []Keepalive{{
					Interval: 5 * time.Millisecond,
					Handler:  func(context.Context, *Conn) error { return heartbeatErr },
				}}
			case "ping-timeout":
				cfg.PingInterval, cfg.PingTimeout = 5*time.Millisecond, 10*time.Millisecond
			case "scheduled":
				cfg.ReconnectInterval = 5 * time.Millisecond
			}
			conn, err := hub.Establish(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			receive(t, ctx, accepted)
			if mode == "forced" {
				conn.ForceReconnect()
			}
			if number := receive(t, ctx, accepted); number != 2 {
				t.Fatalf("reconnect session: %d", number)
			}
			if mode == "keepalive" && !errors.Is(receive(t, ctx, failures), heartbeatErr) {
				t.Fatal("keepalive error was not reported")
			}
			if mode == "ping-timeout" {
				receive(t, ctx, failures)
			}
			conn.Close()
			receive(t, ctx, conn.Done())
		})
	}
}

func TestBackpressureCancelsBlockedHandlerAndReconnects(t *testing.T) {
	ctx := testContext(t)
	endpoint := testServer(t, ctx, func(ctx context.Context, socket *websocket.Conn, _ int) {
		if _, _, err := socket.Read(ctx); err != nil {
			return
		}
		for range 10 {
			if err := socket.Write(ctx, websocket.MessageText, []byte("event")); err != nil {
				return
			}
		}
		echo(ctx, socket, 0)
	})
	hub := newTestHub(t)
	failures := make(chan error, 16)
	conn, err := hub.Establish(ctx, Config{
		Name: "backpressure", URL: endpoint, MessageBuffer: 1,
		RetryInterval: time.Millisecond,
		OnMessage:     func(ctx context.Context, _ *Conn, _ []byte) { <-ctx.Done() },
		OnError:       func(_ context.Context, _ *Conn, err error) { failures <- err },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, []byte("burst")); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, ctx, failures); !errors.Is(err, ErrBackpressure) {
		t.Fatalf("backpressure error: %v", err)
	}
	conn.Close()
	receive(t, ctx, conn.Done())
}

func TestInvalidConfiguration(t *testing.T) {
	hub := newTestHub(t)
	for _, cfg := range []Config{
		{URL: "ws://localhost"},
		{Name: "bad-url", URL: "ftp://localhost"},
		{Name: "bad-interval", URL: "ws://localhost", RetryInterval: -time.Second},
		{Name: "bad-keepalive", URL: "ws://localhost", Keepalive: []Keepalive{{Interval: time.Second}}},
	} {
		if _, err := hub.Establish(t.Context(), cfg); err == nil {
			t.Fatalf("accepted invalid configuration: %+v", cfg)
		}
	}
}
