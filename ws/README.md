# WS 连接框架

从 CAM 的 `back/exgws_v1/exgws.go:242`（`ExgSvcMap`）以及其调用的 `back/exg/wsv2` 提取通用能力。框架只依赖 `github.com/coder/websocket`，通过 `Config` 接入不同服务的协议。

## 结构

| 文件 | 职责 |
| --- | --- |
| `hub.go` | 按名称注册连接、防止重复建立、按模块关闭与整体退出 |
| `conn.go` | 每轮拨号与鉴权、读循环、消息回调、心跳、请求匹配、订阅恢复 |
| `config.go` | 回调、超时、缓冲区和拨号配置 |

连接正常启动时执行：`Prepare → Dial → 启动读循环和消息回调 → Login → 恢复订阅 → Ready → 启动心跳`。异常后取消本轮 context，关闭 socket，等待本轮回调和心跳全部退出，再按 `RetryInterval` 建立下一轮连接。每条逻辑连接独立重试，没有全局健康检查协程。

## 使用

```go
hub := ws.NewHub()
defer hub.Close()

conn, err := hub.Establish(ctx, ws.Config{
    Name: "market/account-a",
    Module: "market",
    URL: "wss://your-service.example/ws",
    Login: func(ctx context.Context, c *ws.Conn) error {
        // 按服务端协议构造鉴权消息，并用唯一 ID 匹配响应。
        response, err := c.Request(ctx,
            []byte(`{"id":"auth-1","op":"login"}`),
            func(data []byte) bool {
                var msg struct { ID string `json:"id"` }
                return json.Unmarshal(data, &msg) == nil && msg.ID == "auth-1"
            })
        if err != nil {
            return err
        }
        return checkAuthResponse(response) // 业务侧检查鉴权是否成功。
    },
    OnMessage: func(ctx context.Context, c *ws.Conn, data []byte) {
        handleMessage(ctx, c.Name(), data)
    },
    OnError: func(ctx context.Context, c *ws.Conn, err error) {
        log.Printf("ws %s: %v", c.Name(), err)
    },
})
if err != nil {
    return err
}
if err := conn.Subscribe(ctx, "orders", map[string]any{
    "op": "subscribe", "channel": "orders",
}); err != nil {
    return err
}

// 退出时取消 ctx，或主动停止并等待退出。
conn.Close()
<-conn.Done()
```

`Establish` 阻塞到首次鉴权成功；首次失败会释放连接并返回错误，业务侧决定何时重试。成功后 ctx 控制整条逻辑连接，断线会自动重试。`Name` 在一个 Hub 中唯一，重连保持同一个 `*Conn`；`hub.Get(name)` 可获取它。`hub.CloseAll(module)` 等待指定模块退出；`hub.Close()` 等待全部连接退出，之后不再接收新连接。

## 简化适配器注册

原来的 `ExgSvcMap + IExchange + Base` 可以换成“名称 → 配置工厂”。每次工厂调用独立创建账户状态；共享无状态方法即可，不需要所有适配器实现一组空方法。

```go
adapters := map[string]func(account string) ws.Config{
    "service-a": newServiceAConfig,
    "service-b": newServiceBConfig,
}

factory, ok := adapters[service]
if !ok {
    return fmt.Errorf("unknown ws service: %s", service)
}
conn, err := hub.Establish(ctx, factory(account))
```

`Prepare(ctx, conn)` 每轮申请凭据并返回实际 URL，例如带 listen key 的地址；`Login(ctx, conn)` 发送鉴权消息、验证响应。凭据可由配置工厂的闭包保存，若多个回调并发访问，需要业务侧同步。

## 心跳与请求

协议级 Ping 默认每 30 秒一次，等待 Pong 的默认超时为 10 秒；`PingInterval: -1` 可关闭它。使用文本 `"ping"` / JSON ping 的服务通过 `Keepalive` 接入：

```go
Keepalive: []ws.Keepalive{{
    Interval: 20 * time.Second,
    Handler: func(ctx context.Context, c *ws.Conn) error {
        requestCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
        defer cancel()
        _, err := c.Request(requestCtx, []byte(`{"op":"ping"}`),
            func(data []byte) bool { return string(data) == "pong" })
        return err
    },
}},
```

心跳回调返回错误会触发重连；如果凭据续期失败只需要记录日志，应由回调处理后返回 nil。`ReconnectInterval` 可定期重建连接；重建时先关闭旧连接，存在短暂断流，业务侧根据需要补偿数据。

`Write` / `WriteJSON` 同步发送文本消息，默认写超时 10 秒；离线时返回错误。`Request` 在发送前登记匹配条件，等待时间由调用方 ctx 决定；断线会终止等待，不会自动重发请求。匹配函数在读循环里执行，应短小、无副作用，使用唯一请求 ID，不得调用 Conn 方法。消息回调与读循环分离，因此回调内可以调用 `Request`。

## 订阅与边界

- `Subscribe(ctx, key, payload)` 发送成功后保存 JSON 消息；同一 key 替换旧记录。重连后重新鉴权，只恢复仍有效的订阅，顺序不保证。`Login` 本轮已经发送的订阅不会再重复恢复。
- `Unsubscribe(ctx, key, payload)` 先删除恢复记录，再发送取消消息；即使离线也不会恢复已取消的订阅。payload 为 nil 时只删除本地记录。发送成功只说明本地写入成功，服务端确认需要协议层自行校验。
- 每轮有一个读循环和一个串行消息回调协程，协议 Ping 与每项自定义心跳各有一个协程。消息回调默认缓冲 64 条；队列满会取消本轮并报告 `ErrBackpressure`，避免无限堆积。已缓冲消息可能随断线丢弃。
- 回调可能在鉴权期间收到消息。所有回调应响应 ctx 取消，否则停止和下一轮重连会等待回调。回调中可以调用 `Conn.Close()`，不要等待自身 `Done()`，也不要调用会等待自身退出的 `Hub.Close()` / `CloseAll()`。
- 关闭采用 `CloseNow` 终止 socket，不等待 WebSocket 关闭握手。连接使用期间不要修改 `DialOptions.HTTPClient`；代理与 TLS 通过调用方提供的 HTTP transport 配置。
- 框架不承诺业务消息持久化、去重或断线补偿。账户活跃扫描、限流、业务开关、交易所协议、CAM 日志和指标均由上层负责。

## 验证

使用 Go 1.27，在仓库根目录执行：

```sh
go test -race ./ws
go test -race ./...
go vet ./...
```

测试使用本地 `httptest` WebSocket 服务，覆盖快速响应、鉴权中请求、消息回调中请求、超时后的迟到响应、鉴权失败清理、名称冲突、停机取消、断线恢复订阅、心跳失败、定时与主动重连、消息处理拥塞。
