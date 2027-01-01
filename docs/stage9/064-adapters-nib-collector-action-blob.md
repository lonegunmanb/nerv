# 分片 064：`adapters/nib/` 分布式沙箱 SPI 桥接（`Collector`/`Action`/`Task`/`Blob`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.1–§3.4 & §6.2、[063-spi-task-and-engine-task-wiring.md](./063-spi-task-and-engine-task-wiring.md) 以及既有 [../../.golangci.yml](../../.golangci.yml) `depguard.no_nib_in_core`。
> **前置依赖**：Stage 9（`063` `internal/spi/task.go`）。
> **工作量预算**：`C=4, B=4, L=0 (0 LOC), S=4, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片首次且唯一地在 **`adapters/nib/`** 中引入真实发布的 `nib` 客户端包 **`github.com/lonegunmanb/sofa/nib/client`** 与 **`github.com/lonegunmanb/sofa/nib/model`**（模块 `github.com/lonegunmanb/sofa`，已被 `.golangci.yml` `depguard.no_nib_in_core` 精确守护），将 `nerv` 四大核心 SPI（`CollectorHost`、`ActionRunner`、`TaskRunner`、`BlobStore`）对接至独立运行的远程 `nib` 服务，同时保证 `adapters/nib` 的全部导出签名 **0 泄露任何 `sofa/nib` 类型**：

1. **零泄露客户端装配（`adapters/nib/client.go`）**：
   - 主仓 `go.mod` 引入 `github.com/lonegunmanb/sofa`（仅 `adapters/nib/` 允许导入其 `nib/client` 与 `nib/model`）；
   - 导出纯标准库 + `nerv/internal/spi` 签名的 `Config`（支持可选 `LocalCollectors`/`LocalActions` 委托）与 `New(cfg Config) (*Adapter, error)`，内部通过包私有窄接口 `nibTransport` 封装真实 `sofa/nib/client.Client`；
2. **防饥饿常驻采集器托管与零丢包 Ingress（`adapters/nib/collector.go`）**：
   - `NibCollectorHost`（`spi.CollectorHost`，`Kind() == "nib"`）对 `ExecutionPureNetworkIO` 在配置了 `LocalCollectors` 时优先委派本地执行；对 `ExecutionComplexOffload`（或无本地委派时）将采集器作为常驻 `TaskSpec` 提交给 `nib`，自动携带防饥饿污点容忍 `tolerations = ["dedicated:nerv"]`、作用域 Ingress 鉴权 Token 与 `nerv` Ingress 回调地址；
   - **严禁通过 `nib` 有损内存广播 `WSHub` 传输业务 `signal`**：`Adapter.HandleIngressBatch` 校验作用域 Token，补齐 `ev.IngestedAt` 并校验 `ev.Validate()` 后逐条投递 `sink(ctx, ev)`，仅当全部持久化成功才返回 `nil`（`200 OK`）供采集器推进 `Checkpoints().Save`；
3. **确定性 `TaskID`、`RequeueOnWorkerLoss` 映射、阻塞轮询与无状态 `Reconcile`（`adapters/nib/runner.go`）**：
   - 确定性 SHA-256 `TaskID` 仅由 `(namespace="nerv", kind="nerv.reflex"|"nerv.task", id=operationID)` 派生（`OwnerRef.SubID` 元数据记录 `req.Provider + "." + req.ActionType` / `req.TaskType`），确保冷重启后即使 `remoteRef == ""`，`Reconcile(ctx, operationID, "")` 仍能 100% 重建相同 `TaskID`！
   - 精准对齐真实 `sofa/nib/model.TaskSpec.RequeueOnWorkerLoss *bool`：`IdempotencyIdempotent`/`IdempotencyReconcilable` → `RequeueOnWorkerLoss = true`；**`IdempotencyNonReplayable` → `RequeueOnWorkerLoss = false`**（Worker 失联绝不自动重放，映射 `spi.ActionStatusUnknown` 交由 `ReflexActor` 进人工裁决！）；
   - `Execute` 与 `RunTask` 在提交后按 `Config.PollInterval` 持续轮询直至终态/人工阻塞态或 `ctx`/超时到期（始终填回 `RemoteRef = taskID`）；`Reconcile` 只读查询 `GetTask` + `ListDecisions(ctx, DecisionFilter{TaskID: taskID})`；
4. **`NibBlobStore` Claim-Check 卸载（`adapters/nib/blob.go`）**：
   - 实现 `spi.BlobStore`（`Put`/`Get`/`Stat`/`Delete`），通过真实 `sofa/nib/client.Client.PresignBlob` 获取预签名 URL 并执行 HTTP `PUT`/`GET`/`HEAD`/`DELETE`，强校验 SHA-256 摘要完整性防篡改/截断。

- **绝对禁止事项**：
  - **严禁**在 `cmd/`、`internal/`、`pkg/`、`providers/` 任何文件中导入 `github.com/lonegunmanb/sofa/nib` 或 `github.com/lonegunmanb/nib`；
  - **严禁**在 `adapters/nib` 的导出结构体/函数签名中暴露任何 `sofa/nib` 包类型；
  - **严禁**通过 `WSHub` 接收业务信号或将 `IdempotencyNonReplayable` 设为 `RequeueOnWorkerLoss = true`；
  - **严禁**在持锁期间调用任何带 `ctx` 的远程 `nib` HTTP/RPC（100% 遵守 `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Modify | `go.mod` | — | 引入 `github.com/lonegunmanb/sofa`（仅 `adapters/nib/` 允许导入 `sofa/nib/...`，受 `depguard` 严格隔离） |
| Modify | `go.sum` | — | 锁定新增依赖校验和 |
| Create | `adapters/nib/client.go` | `nibadapter` | `Config`、`Adapter`（零 `nib` 类型泄露构造器）、`nibTransport` 窄接口与真实 `sofa/nib/client` 封装 |
| Create | `adapters/nib/collector.go` | `nibadapter` | `NibCollectorHost`（混合路由、`dedicated:nerv`、作用域 Token 校验、`HandleIngressBatch` 与 `Stop` 取消） |
| Create | `adapters/nib/runner.go` | `nibadapter` | `NibActionRunner` & `NibTaskRunner`（SHA-256 `TaskID`、`RequeueOnWorkerLoss`、终态轮询与 `ListDecisions` 对账） |
| Create | `adapters/nib/blob.go` | `nibadapter` | `NibBlobStore`（`PresignBlob` + HTTP `PUT`/`GET`/`HEAD`/`DELETE` 与 SHA-256 完整性校验） |
| Create | `adapters/nib/adapter_test.go` | `nibadapter_test` | 零 `nib` 导入的外部包测试 + 假 `nib` Server 5 探针对抗矩阵 `TestNibAdapter_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `adapters/nib/client.go`（零泄露门面、混合路由委派与常量）

```go
const (
    TolerationDedicatedNerv = "dedicated:nerv"
)

type Config struct {
    BaseURL         string
    BearerToken     string
    IngressURL      string            // nerv 幂等 Ingress 地址，供常驻采集器 POST 信号批次
    HTTPClient      *http.Client      // 可选；nil 时使用安全超时客户端
    LocalCollectors spi.CollectorHost // 可选；非 nil 时 ExecutionPureNetworkIO 委派本地
    LocalActions    spi.ActionRunner  // 可选；非 nil 时 ExecutionPureNetworkIO 委派本地
    PollInterval    time.Duration     // Execute/RunTask 轮询间隔，默认 200ms
    Now             func() time.Time
}

func New(cfg Config) (*Adapter, error)
func (a *Adapter) CollectorHost() spi.CollectorHost
func (a *Adapter) ActionRunner() spi.ActionRunner
func (a *Adapter) TaskRunner() spi.TaskRunner
func (a *Adapter) BlobStore() spi.BlobStore
func (a *Adapter) HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error
```
- `Config` 与 `Adapter` **不暴露任何 `sofa/nib` 包类型**；内部封装真实 `sofa/nib/client.Client` 到包私有 `nibTransport`（方法：`SubmitTask`、`GetTask`、`CancelTask`、`ListDecisions`、`PresignBlob`）。

### 3.2 `adapters/nib/collector.go`、`runner.go` 与 `blob.go`

- **`NibCollectorHost`**：
  - `Start(ctx, spec, sink)`：校验 `spec.Validate()` 与 `sink != nil`；若 `spec.Execution == spi.ExecutionPureNetworkIO && a.cfg.LocalCollectors != nil`，直接委派 `LocalCollectors.Start`；否则生成 32 字节高熵作用域 Token（`crypto/rand`），携带 `Tolerations: [TolerationDedicatedNerv]` 与 `NERV_INGRESS_URL`/作用域 Token 提交常驻 `TaskSpec` 至 `nib`；重复 `spec.ID` 返回错误；
  - `HandleIngressBatch`：使用 `subtle.ConstantTimeCompare` 校验作用域 Token（缺失/不匹配返回导出哨兵 `ErrIngressUnauthorized`），对每条 `ev` 补齐 `ev.IngestedAt = a.now().UTC()`（若为零值）并调用 `ev.Validate()`（非法载荷返回导出哨兵 `ErrIngressInvalid`），在读锁拷贝 `sink` 后于锁外逐条投递；任一条失败立即返错使采集器绝不推进游标；
  - `Stop(ctx, collectorID)`：区分本地委派与远端 `nib` 采集器分别回收，并立即吊销旧作用域 Token。
- **`NibActionRunner` & `NibTaskRunner`**：
  - `DeterministicTaskID(kind, operationID string) string`：对 canonical JSON `{"namespace":"nerv","kind":kind,"id":operationID}` 求 SHA-256 十六进制（前缀 `nerv-`）；`OwnerRef.SubID` 元数据填写 `req.Provider + "." + req.ActionType`（或 `req.TaskType`），但不参与 `TaskID` 哈希，保证 `Reconcile(ctx, operationID, "")` 冷重启后可独立重建 `TaskID`！
  - `Execute(ctx, req)`：校验 `req.Validate()`；若 `req.Execution == spi.ExecutionPureNetworkIO && a.cfg.LocalActions != nil` 直接委派本地；否则按 `IdempotencyNonReplayable` 设 `RequeueOnWorkerLoss = ptr(false)`（其余设 `ptr(true)`）、携带 `Tolerations: [TolerationDedicatedNerv]` 提交 `nib`，并按 `PollInterval` 轮询 `GetTask` 直至终态/人工阻塞态或 `ctx`/`req.Timeout` 到期，始终填回 `ActionReceipt.RemoteRef = taskID`（仅在 `Execute` 到期仍未终结时返回 `ActionStatusPending`）；
  - **状态映射表（`Execute` 终态判定与 `Reconcile` 同源）**：
    - `SUCCEEDED` → `spi.ActionStatusSucceeded`
    - `FAILED` / `CANCELED` / `CANCELLED` → `spi.ActionStatusFailed`
    - `CONFLICT` → `spi.ActionStatusConflict`
    - `QUEUED` / `PENDING` / `RUNNING` → `spi.ActionStatusPending`
    - `RESULT_UNKNOWN` / `LOST` / `WAITING_HUMAN` / 未知态 → `spi.ActionStatusUnknown`（`Reconcile` 同时调用 `ListDecisions(ctx, DecisionFilter{TaskID: taskID})` 检查人工裁决是否已终结并收敛至 `Succeeded`/`Failed`）；
  - `NibTaskRunner.RunTask(ctx, req)`：校验 `req.Validate()`（含 `<= 120s` 硬上限），以 `Kind = "nerv.task"`、`Tolerations: [TolerationDedicatedNerv]`、`RequeueOnWorkerLoss = ptr(true)`（只读可重跑）提交并轮询直至终态返回 `OutputJSON`。
- **`NibBlobStore`**：
  - `Put`/`Get`/`Stat`/`Delete` 通过 `PresignBlob` 获取预签名 URL 后以受控 `HTTPClient` 执行 `PUT`/`GET`/`HEAD`/`DELETE`；`Put` 与 `Get` 均强制校验 `sha256(data) == digest` 防篡改/截断。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，假 `nib` Server 零外部依赖）

1. **`adapters/nib/adapter_test.go`（`package nibadapter_test`，严格零 `sofa/nib` 导入，含 `TestNibAdapter_Adversarial`）**：
   - **Probe 1（确定性 `TaskID` + `dedicated:nerv` + `RequeueOnWorkerLoss` + 混合路由委派）**：断言相同 `(kind, operationID)` 多次提交产出位级一致 `TaskID`；所有发往假 `nib` 的请求均含 `tolerations = ["dedicated:nerv"]`；`IdempotencyNonReplayable` 强制设 `requeue_on_worker_loss = false`（其余为 `true`）；配置 `LocalActions`/`LocalCollectors` 时 `ExecutionPureNetworkIO` 走本地、零打扰假 `nib`；
   - **Probe 2（Worker 失联 / `WAITING_HUMAN` + 空 `remoteRef` 冷重启 `Reconcile` 收敛）**：模拟假 `nib` 在 `non_replayable` 动作中返回 `LOST`/`WAITING_HUMAN`，断言 `Execute` 轮询收敛返回 `ActionStatusUnknown` 且假 `nib` 未收到重复提交；以 **`remoteRef == ""`** 调用 `Reconcile(ctx, operationID, "")` 断言自动重建 `TaskID` 并经 `ListDecisions` 在人工批准后收敛为 `ActionStatusSucceeded`；
   - **Probe 3（常驻采集器 Ingress 作用域鉴权、`ev.Validate()` 与失败不推游标）**：验证错误/跨采集器 Token 被拒、非法 `EventEnvelope` 被拒、`sink` 返回错误时 `HandleIngressBatch` 向上返错（上游不推游标），且 `Stop` 后旧 Token 立即失效；
   - **Probe 4（`NibTaskRunner` `<= 120s` 边界 + `NibBlobStore` `PresignBlob` SHA-256 篡改拦截）**：验证 `> 120s` `TaskRequest` 被前置拒收零网络请求；假 `nib` `PresignBlob` 返回指向测试 HTTP 服务的 URL，验证 `Put`/`Get`/`Stat`/`Delete` 全通路并在返回被篡改字节时 `Get` 校验摘要失败 Fail-Closed；
   - **Probe 5（编译期零 `nib` 类型泄露 + `depguard` 全局门禁收口）**：`package nibadapter_test` 零 `sofa/nib` 导入即构成编译期零泄露证明；执行 `go run ./scripts/check-go-quality.go` 确认 `depguard` `no_nib_in_core`、`no_ctx_call_under_lock`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
