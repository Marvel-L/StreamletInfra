# StreamletInfra

可复用的 Go 基础设施组件。目前提供基于 Redis 租约的多实例选主：多个服务副本共用一个 key，获得租约的副本运行主任务，其余副本等待接管。

## 主实例选取

源自合同项目 `pkg/masterelection/master_election.go` 的实现思路：

1. `SET key token NX PX ttl`：只有 key 不存在时才能抢占，并设置有效期。
2. 每个选主任期生成随机 token；Lua 先比较 token，再执行 `PEXPIRE` 续租。
3. Lua 先比较 token，再执行 `DEL` 释放，避免旧实例删除新实例的租约。
4. 实例崩溃后租约到期，其他实例下一轮竞争时接管。

这里使用公开的 `go-redis/v9`，不依赖合同系统的业务代码或内部 SDK。`Backend` 接口把选主流程与 Redis 操作分开，后续组件可按能力新增独立目录。

## 使用

项目沿用现有 `go.mod` 的 Go 1.27 要求。

```go
client := redis.NewClient(&redis.Options{
    Addr: "localhost:6379",
    ContextTimeoutEnabled: true,
})
defer client.Close()

elector, err := masterelection.New(
    masterelection.NewRedisBackend(client),
    masterelection.Config{Key: "myapp:production:scheduled-task"},
)
if err != nil {
    return err
}
return elector.Run(ctx, func(leaderCtx context.Context) error {
    // 主任务必须响应取消；返回前等待自己启动的 goroutine 结束。
    return runScheduledTask(leaderCtx)
})
```

所有参与同一选举的实例必须访问同一个 Redis 及同一个 key。不同环境、服务、任务使用不同 key。客户端需启用 `ContextTimeoutEnabled`，并在 `Run` 返回后关闭。`IsMaster()` 是线程安全的本地状态，业务任务的生命周期由回调里的 context 控制。

根目录包含可运行示例。启动 Redis 后，在两个终端分别执行：

```sh
REDIS_ADDR=localhost:6379 go run .
```

一个终端执行主任务，另一个等待；退出当前主实例后，等待实例接管。支持 `REDIS_USERNAME`、`REDIS_PASSWORD`、`ELECTION_KEY` 和作为诊断标识的 `HOSTNAME` 环境变量。

## 配置与退出

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `Key` | 必填 | 一组实例共享的选主 key |
| `Identity` | 空 | token 的可读前缀；每次 Run 仍生成随机部分 |
| `TTL` | 40 秒 | 租约有效期 |
| `RenewInterval` | 10 秒 | 主实例续租间隔 |
| `RetryInterval` | 5 秒 | 从实例竞争间隔 |
| `OperationTimeout` | 3 秒 | 单次后端操作上限 |

原实现是 40 秒 TTL、30 秒循环。本组件保留 40 秒 TTL，并把续租提前到 10 秒、竞争间隔设为 5 秒，给网络延迟留出余量。续租间隔加操作超时必须小于 TTL；TTL 至少 1 毫秒，并向下取整到毫秒。每次成功续租后的本地有效期从请求开始计算，避免把网络耗时误算成额外租期。

`Run` 抢到主后只运行回调一次。正常取消时，先取消主任务，继续续租等待任务结束，再释放租约。续租报错、token 不匹配或本地租期到期时，立即撤销本地主状态并取消任务，等待回调结束后返回 `ErrLeadershipLost`。抢占阶段的后端错误、回调错误和释放错误会返回调用者；调用者可按自己的重启策略再次调用 `Run`。同一对象不允许并发 `Run`。

回调应在取消时清理资源并返回 `nil`；如果返回 `context.Canceled`，`Run` 也会返回该错误。停机等待时间取决于业务回调，无法强制终止不响应 context 的任务。

## 适用范围与边界

适合多个 HTTP 副本中只由一个副本执行的定时扫描、协调任务或后台调度。K8s 可以管理这些副本；副本之间的业务选主仍由组件负责，也可以另行实现基于 K8s Lease 的选主。

Redis 租约依赖后端的一致性。长时间进程暂停、网络分区、Redis 故障切换或未及时停止的业务任务都可能造成工作重叠。随机 token 防止误续租、误删锁，但不是递增的 fencing token；本组件不保证任务恰好执行一次。关键写入仍需唯一键、幂等或下游验证的 fencing 机制。业务回调也必须给外部请求传递 context。

## 验证

```sh
go test -race ./...
go vet ./...
```

测试使用 miniredis 验证 Redis 命令与 Lua 行为，并验证竞争、接管、续租失败、超时和停机顺序；不替代真实 Redis 集群故障演练。
