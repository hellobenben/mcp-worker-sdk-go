# mcp-worker-sdk-go

适用于 Gateway Worker API v1。Go 1.26.1，仅使用标准库。

## 安装

在使用方执行 `go get github.com/hellobenben/mcp-worker-sdk-go@<提交或版本>`，提交 go.mod 和 go.sum。v0.1.0 不含本版接管回调。跨仓联调可用 `go work init . <SDK工作树路径>`，已有工作区则执行 `go work use <SDK工作树路径>`。

```go
import mcpworker "github.com/hellobenben/mcp-worker-sdk-go"
```

## Client

`mcpworker.NewClient(Config{BaseURL, Token, InstanceID, HTTPClient, Now, RequestTimeout, UserAgent})` 返回显式操作：`FetchConfig`、`ReportReady`、`Claim`、`Start`、`Heartbeat`、`Recoverable`、`Takeover`、`Complete`、`ClaimOperation`、`CompleteOperation`。请求带 Bearer 令牌与 `X-Request-ID`，不跟随重定向，响应上限 8 MiB。协议错误解析为 `*mcpworker.Error`（`Status/Code/Message/RequestID`），`Retryable` 仅对 429、5xx 与传输错误为真。显式调用方须在第一次请求前设置并保留 RequestID 和完整请求，响应不明时原样重试。留空由客户端生成单次请求号。Runtime 会在重试期间保留原空闲量和目的地修订，过期或失权的领取不能开工。

业务目录注册单独使用指向 Admin 的 Client，调用 `Register(ctx, destination, registrationToken, Registration{Generation, Tools})`。注册令牌只能用于指定目的地，禁止复用运行令牌。同代次重发须保留相同目录，更改目录时增加代次。注册成功后仍需通过运行端拉取配置、上报已加载版本并确认就绪。长任务可直接使用 Client 管理租约，在本地持久化任务关联和终态，收到确认后再标记已发布。

## Runtime

`mcpworker.NewRuntime(RuntimeConfig{Client, InstanceID, Concurrency, PollWait, PollBackoff, MaxBackoff, LeaseRenewEvery, ConfigRefreshEvery, ShutdownTimeout, Evidence, Now, Random, Logf}, handler)`，`Run(ctx)` 直到进程取消：

1. 首次全量拉取配置；失败直接返回错误，不领取任务。
2. `Handler.ApplyConfig` 返回成功加载的当前修订。调度取本地加载与 `ReportReady` 确认的交集。服务端拒绝项停止领取和核对。配置加载失败或断档时重新全量拉取。恢复处理器可以继续加载禁用目的地，以便核对已开工的任务。只有启用的目的地可以新领。
3. 按本机空闲量与就绪目的地领取，校验 `definitionRevision`，先 `Start` 再 `Handle`；心跳批量续租并检查取消，取消上下文传递给处理器。
4. 结果不明时提交 `review_required`；完成后以同一请求号/内容重试 `Complete` 直至确认、明确拒绝或停机期限。
5. `ShutdownTimeout` 内停止领取与管理作业，等待在途任务并补交结果；不发起新的业务调用。
6. 管理作业循环：`ClaimOperation` → `Handler.Discover` → `CompleteOperation`。

领取超批返回 409 capacity_exceeded。Runtime 丢弃该请求号，将本次批量减半至最少一项，并按最新空位和就绪列表重新申请。409 lease_expired、stale_generation、request_conflict、conflict 和 410 claim_expired 均停止原请求。429 backoff、500 internal 或响应不明时保留原号和全部参数，按配置上限退避。完成确认以 confirmed 为准，released 为 false 时也停止重试。

批量心跳被明确拒绝为超批时，Runtime 从同一任务开始缩小批次并记住本进程的上限。恢复扫描为只读分页，每页至多 64 项，与新工作领取上限分开。

## 支持范围与恢复责任

- 支持：Gateway Worker API v1 的全部操作、长轮询退避、多目的地单实例、限时停机、批量续租。
- 恢复责任：SDK 不会重跑结果不明的业务。需要「外部副作用至多一次」的处理器应注入 `EvidenceStore`：`Begin` 在调用前记录 `started`，`Finish` 记录冻结结果，Gateway 确认释放后 `Confirm`。结果落库失败时只提交 `review_required`，保留原占用和启动记录，等待核对。查到 `done` 只补交原结果；查到 `started` 无结果提交 `review_required` 等待核对；指纹冲突不执行。`EvidenceStore` 的持久化与权限由使用方实现。
- 凭据与任务参数不写入日志。

## 空白副本核对

Client.Recoverable 按就绪目的地、修订、After 游标及 Limit 查询，仅返回元数据。Takeover 须原样传回 WorkerID 和 Generation。RuntimeConfig.Recover 仅用于无本地 Evidence 的执行器，复用本机执行槽、心跳和停机上限。接管后先心跳再执行 Recover，绝不 Start。首次 Handle 和 Recover 均通过 Job.CancelRequested 读取取消意图，或等待 Job.Cancellation() 单次关闭。每代独立，失租和停机通过 ctx.Done() 传递，通过 Job.CheckLease 在外调前重新确认权限。租约到期和撤权取消上下文。核对回调自行限制原调用的等待窗口，不得重发。未设置 Recover 的执行器保持原行为。

## Worker v1 request identity

Generation jobs expose `job.Input.Context.RequestContext` after Start or a successful takeover. All four members are strings. The SDK validates the wire format before dispatch and checks presence against the configured destination protocol. HTTP, MCP and restricted @delivery tasks omit this field. Never log it or expand it into forwarded headers. A recovery handler reconciles by the original task ID and must never submit another model call.

## Host observation

Configure RuntimeConfig.OnReady for the initial accepted readiness report. Observe receives only an item identity, kind, generation and its optional traceContext. Return contextual values and a terminal callback. The runtime preserves the lifecycle, deadline and completion budgets. Multi-item renewal receives all item contexts via Renewal. A recovery or manual delivery links to the original source, and an operation starts independently. Neither credentials nor work inputs belong in a tracing carrier.
