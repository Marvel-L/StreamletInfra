# StreamletInfra

可复用的 Go 基础设施组件，提供 Redis 多实例选主、分布式锁、缓存治理和 WebSocket 连接管理。

WebSocket 框架见 [ws/README.md](ws/README.md)：使用 `Hub + Conn + Config` 接入协议，支持鉴权、消息回调、心跳、请求响应、自动重连与订阅恢复。

## 选主逻辑

多个实例竞争同一个 Redis key。`SET NX` 成功的实例成为主实例，定期通过 Lua 校验 token 后续租；停止时用 Lua 校验 token 后释放。主实例崩溃后，租约到期，其他实例继续竞争接管。

实现集中在 `masterelection/elector.go`：租期 40 秒，每 10 秒抢占或续租一次，单次操作超时 3 秒。`IsMaster()` 使用线程安全的本地租期判断身份，续租失败会清除主状态。

## 使用

```go
client := redis.NewClient(&redis.Options{
    Addr: "localhost:6379",
    ContextTimeoutEnabled: true,
})
elector, err := masterelection.New(client, "myapp:production:master")
if err != nil {
    return err
}
go func() {
    if err := elector.Run(electionCtx); err != nil {
        log.Printf("election stopped: %v", err)
    }
}()

// 在业务任务入口检查身份。
if elector.IsMaster() {
    runTask()
}
```

`Run(ctx)` 阻塞执行选主循环；取消 context 后停止并释放租约。业务任务由调用方管理，停机时先停止并等待业务任务结束，再取消选主循环、等待 `Run` 返回，最后关闭 Redis 客户端。根目录示例展示了这个顺序。

同一组选主使用同一个 Redis 和 key；不同环境或任务组使用不同 key。同一个 Elector 不允许并发 `Run`。

## 运行与验证

使用 Go 1.27。启动 Redis 后，在两个终端分别执行 `go run .`，仅主实例输出任务日志。可通过 `REDIS_ADDR`、`REDIS_USERNAME`、`REDIS_PASSWORD` 和 `ELECTION_KEY` 设置连接与选主 key。

```sh
go test -race ./...
go vet ./...
```

## 边界

`IsMaster()` 是一次本地判断，已经开始的任务不会因身份变化自动停止。长任务需要业务侧管理取消；关键写入需要幂等或下游 fencing 校验。Redis 租约受网络、进程暂停和 Redis 故障切换影响，不保证任务恰好执行一次。
