# 分片 063：`task` 只读短任务 SPI、`LocalTaskRunner` Fail-Closed 与 Engine 锁外接线

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §4 & §6.2 以及既有 [../../internal/spi/action.go](../../internal/spi/action.go)、[../../internal/lang/types.go](../../internal/lang/types.go)、[../../internal/replay/eval.go](../../internal/replay/eval.go)、[../../internal/runtime/engine/judge_wire.go](../../internal/runtime/engine/judge_wire.go)、[../../internal/runtime/engine/engine.go](../../internal/runtime/engine/engine.go)。
> **前置依赖**：Stage 7（`048` `judge_wire.go` 锁外异步调度模式与 `AuthzEpoch` 过期拦截）。
> **工作量预算**：`C=4, B=3, L=1 (engine.go + eval.go 最小增量挂点), S=4, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 **100% 零 `nib` 核心** 的前提下，正式冻结并打通 `4 + 3` 原语中最后一个外部只读原语 **`task`（`<= 120s` 沙箱只读短任务）** 的 SPI、本地 Fail-Closed 守卫、`ExprEvaluator` 表达式求值与 `Engine` 锁外调度链路，为 `064`（`adapters/nib/`）和 `066`（`nib_go_eval`/`nib_rust_eval`）铺平零侵入挂载底座：

1. **冻结 `task` SPI 与 `<= 120s` 硬超时上限（`internal/spi/task.go`）**：
   - 定义 `MaxTaskTimeout = 120 * time.Second`、`TaskStatus`（`succeeded`/`failed`/`timeout`/`stale`/`denied`）、`TaskRequest`、`TaskResult` 与 `TaskRunner` SPI（`RunTask(ctx context.Context, req TaskRequest) (TaskResult, error)`、`Kind() string`）；
   - `TaskRequest.Validate()` 强制校验 `CausalEnvelope`、`OperationID == Causal.OperationID`、`Provider`/`TaskType` 非空、`Execution == ExecutionComplexOffload`、`0 <= Timeout <= MaxTaskTimeout`（`0` 归一化为 `MaxTaskTimeout`，`> 120s` 直接拒收）以及非空 `PayloadJSON` 必须为合法 JSON；
2. **本地 Fail-Closed 守卫（`internal/runtime/local/task_runner.go`）**：
   - 落地 `NewLocalTaskRunner()`（实现 `spi.TaskRunner`）：**任何 `RunTask` 调用一律 Fail-Closed 返回 `spi.ErrNibRequired`**（绝不在 `nerv` 本地进程执行任何 shell、子进程、容器或自定义代码！）；
3. **`ExprEvaluator` `task` 求值与 `Engine` 锁外异步调度（`internal/replay/eval.go` + `internal/runtime/engine/{task_wire.go,engine.go}`）**：
   - 在 `internal/replay/eval.go` 增量编译 `plan.Tasks`，新增 `EvalTaskWhen`、`EvalTaskAttrs` 并在 `EvalContext` 新增 `TaskResults` 绑定至 `hclCtx.Variables["task"]`（暴露 `task.<type>.<name>.<output_field>`，严格对齐 `internal/lang/types.go`）；
   - 在 `EngineConfig` 增量增加可选 `Tasks spi.TaskRunner`（`nil` 时默认回退 `local.NewLocalTaskRunner()`），复用 `judgeTaskGate` 模式（`taskGate` + `taskCtx`/`taskCancel`，在 `Start()`/`Stop()` 中正确 `reopen()`/`close()`/`cancel()`/`wait()` 防 goroutine 泄露，并提供 `WaitTaskIdle(ctx)`）；
   - 收到 `TaskResult` 后严格校验 `unit != nil && !unit.fenced.Load() && unit.lifecycleStatus() == store.UnitStatusActive && unit.record.AuthzEpoch == dispatchEpoch`（覆盖 `cutover`、`SleepUnit`、`ResolveUnit` 与 `Retire`！），过期则记为 `TaskStatusStale` 并丢弃下游触发；
   - `TaskStatusSucceeded` 时构造合成事件（`SignalType: "task"`, `SignalName: node.Address + ".succeeded"`，严格对齐 `internal/lang/types.go` `task.<type>.<name>.succeeded`），将解码后的 `OutputJSON` 通过 `selfResult`（`self.result.<field>`）与 `TaskResults`（`task.<type>.<name>.<field>`）注入下游 `gate`/`reflex`/`judge` 评估路径。

- **绝对禁止事项**：
  - **严禁**在 `internal/spi/`、`internal/replay/`、`internal/runtime/local/` 或 `internal/runtime/engine/` 导入 `nib`、SQLite 或执行任何本地子进程/代码求值；
  - **严禁**在 `engine.go` 或 `eval.go` 中重构无关逻辑（仅允许最小外科增量挂点）；
  - **严禁**在持任何互斥锁期间调用 `TaskRunner.RunTask` 或 `Store` I/O（100% 通过 `no_ctx_call_under_lock`）；
  - **严禁**修改四大 Actor TLA+ 规约。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `internal/spi/task.go` | `spi` | `MaxTaskTimeout`、`TaskStatus`/`TaskRequest`/`TaskResult`/`TaskRunner` SPI 与校验 |
| Create | `internal/spi/task_test.go` | `spi_test` | `TaskRequest.Validate()`（含 `0`/`120s`/`121s`、`OperationID` 一致性、`ExecutionComplexOffload` 与 JSON 校验） |
| Create | `internal/runtime/local/task_runner.go` | `local` | Fail-Closed `NewLocalTaskRunner()`（恒返回 `spi.ErrNibRequired`，`Kind() == "local-fail-closed"`） |
| Create | `internal/runtime/local/task_runner_test.go` | `local_test` | 验证 `LocalTaskRunner` 绝不本地执行并恒返回 `spi.ErrNibRequired` |
| Modify | `internal/replay/eval.go` | `replay` | 增量编译 `plan.Tasks`、新增 `EvalTaskWhen`/`EvalTaskAttrs` 与 `EvalContext.TaskResults` 绑定 `task.*` |
| Create | `internal/runtime/engine/task_wire.go` | `engine` | `Engine` 锁外 `task` 调度、`WaitTaskIdle`、活跃/代际过期拦截、遥测持久化与 `task.*.succeeded` 回流 |
| Create | `internal/runtime/engine/task_wire_test.go` | `engine_test` | `FakeTaskRunner` 异步回流、`ErrNibRequired` Fail-Closed、`cutover`/`SleepUnit` 丢弃与 5 探针对抗矩阵 `TestTaskWire_Adversarial` |
| Modify | `internal/runtime/engine/engine.go` | `engine` | `EngineConfig.Tasks`、`taskGate`/`taskCtx` 启停挂点、`eventMatchesOn`/`gateOnSlotValues` 支持 `"task"` 及 `drain` 触发 `dispatchJudges` |

---

## 3. 保姆级实现细则

### 3.1 `internal/spi/task.go`（冻结契约与 `<= 120s` 硬门禁）

```go
const MaxTaskTimeout = 120 * time.Second

type TaskStatus string

const (
    TaskStatusSucceeded TaskStatus = "succeeded"
    TaskStatusFailed    TaskStatus = "failed"
    TaskStatusTimeout   TaskStatus = "timeout"
    TaskStatusStale     TaskStatus = "stale"
    TaskStatusDenied    TaskStatus = "denied"
)

type TaskRequest struct {
    OperationID string
    Provider    string
    TaskType    string
    Execution   ExecutionClass
    Timeout     time.Duration
    PayloadJSON []byte
    Causal      protocol.CausalEnvelope
}

type TaskResult struct {
    OperationID  string
    Status       TaskStatus
    OutputJSON   []byte
    ErrorMessage string
    LatencyMS    int64
    ObservedAt   time.Time
}

type TaskRunner interface {
    RunTask(ctx context.Context, req TaskRequest) (TaskResult, error)
    Kind() string
}
```
- `TaskRequest.Validate()`：校验 `Causal.Validate()`、`OperationID == Causal.OperationID`、`Provider`/`TaskType` 非空、`Execution == ExecutionComplexOffload`、`Timeout >= 0 && Timeout <= MaxTaskTimeout`、以及 `len(PayloadJSON) > 0` 时 `json.Valid(PayloadJSON) == true`；
- 提供 `EffectiveTimeout() time.Duration`（`Timeout == 0` 返回 `MaxTaskTimeout`）。

### 3.2 `internal/replay/eval.go` 与 `internal/runtime/engine/{task_wire.go,engine.go}`（严格对齐真实求值与锁外模型）

- **`internal/replay/eval.go` 增量**：
  - 在 `ExprEvaluator` 增量保存编译后的 `tasks map[string]compiledTask`（`when` 与 `attrs` 表达式）；
  - 新增 `EvalTaskWhen(taskAddr string, ec EvalContext) (bool, error)` 与 `EvalTaskAttrs(taskAddr string, ec EvalContext) (map[string]any, error)`；
  - `EvalContext` 新增 `TaskResults map[string]map[string]any`（key 为 `task.<type>.<name>`），在 `buildBaseHCLContext` 中组装嵌套 `hclCtx.Variables["task"]`（对齐 `JudgeAnswers` → `hclCtx.Variables["judge"]`）。
- **`internal/runtime/engine/task_wire.go`**：
  - **状态持久化键与 Actor ID**：`KeyTaskResult = "nerv:task:result"`、`KeyTaskAuditPrefix = "nerv:task:audit:"`，`actorID = encodeActorID(unitID, taskAddr, resourceKey)`；
  - **确定性 `OperationID`**：对齐 `judge_wire.go` `judgeIdentityBinding`，对 JSON 结构体 `taskIdentityBinding{UnitID, PlanRevision, TaskAddr, ResourceKey, SourceEventID, AuthzEpoch}` 求 SHA-256（避免原始分隔符碰撞！）；
  - **锁外并发执行与完整过期守卫**：
    - 在 `dispatchTasks` 中经 `e.taskGate.admit()` 登记在途计数，在 goroutine 内以 `context.WithTimeout(e.taskCtx, req.EffectiveTimeout())` 锁外调用 `e.taskRunner().RunTask(runCtx, req)`；
    - 返回后在 `e.mu` 短临界区内读取 `unit := e.units[unitID]` 并严格判定：`active := unit != nil && !unit.fenced.Load() && unit.lifecycleStatus() == store.UnitStatusActive && unit.record.AuthzEpoch == dispatchEpoch`（同步拦截 `cutover`、`SleepUnit`、`ResolveUnit` 与 `Retire`！）；
    - `!active` → 记录 `TaskStatusStale` 并丢弃下游；`errors.Is(err, spi.ErrNibRequired)` → 记录 `TaskStatusDenied`；`errors.Is(err, context.DeadlineExceeded)` → 记录 `TaskStatusTimeout`；
    - `res.Status == TaskStatusSucceeded` → 构造合成内部事件（`SignalType: "task"`, `SignalName: node.Address + ".succeeded"`, `selfResult: decodedOutput`, `taskResults[node.Address] = decodedOutput`），入队驱动下游 `gate`、`reflex` 与 `judge`（在 `engine.go` 的 `eventMatchesOn`、`gateOnSlotValues` 放行 `ev.SignalType == "task"`，并在 `drain` 中对 `internal.isTask` 事件调用 `e.dispatchJudges`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零 `nib` / 零网络 / 零 `time.Sleep`）

1. **`internal/spi/task_test.go` + `internal/runtime/local/task_runner_test.go`（Probe 1）**：
   - 验证 `Timeout == 0`（`EffectiveTimeout() == 120s`）与 `Timeout == 120s` 通过，`Timeout == 121s` / `< 0`、`OperationID != Causal.OperationID`、非法 `PayloadJSON`、`ExecutionPureNetworkIO` 均被 `Validate()` 拒收；`NewLocalTaskRunner().RunTask` 恒返回 `errors.Is(err, spi.ErrNibRequired)`；
2. **`internal/runtime/engine/task_wire_test.go`（含 `TestTaskWire_Adversarial`，Probe 2–5）**：
   - **Probe 2（未挂载 `nib` 时 Fail-Closed + 下游零误触发）**：`EngineConfig.Tasks == nil` 触发含 `task` 块的单元，经 `WaitTaskIdle(ctx)` 断言遥测落盘 `TaskStatusDenied`、下游 `reflex` 触发次数 `== 0`；
   - **Probe 3（`FakeTaskRunner` 锁外成功回流 + `task.*.succeeded` / `self.result` / `task.<type>.<name>.*` 全链路消费）**：真实编译含 `on = task.<type>.<name>.succeeded` 并引用 `self.result.<field>` 与 `task.<type>.<name>.<field>` 的 `.nerv.hcl`，断言精确驱动下游 `gate` 与 `reflex`（且 `-race` 并发零竞态）；
   - **Probe 4（通道同步确定性验证 `cutover` 与 `SleepUnit`/`ResolveUnit` 在途过期丢弃）**：在 `FakeTaskRunner` 中使用 `startedCh`/`releaseCh` 通道同步（零 `time.Sleep`！）将任务卡在途，分别执行 `cutover`（递增 `AuthzEpoch`）与 `SleepUnit` 后释放旧任务返回成功，断言均被判为 `TaskStatusStale` 且下游零触发；
   - **Probe 5（短超时取消传播 + `Engine.Stop` 零泄露 + 全局门禁收口）**：`FakeTaskRunner` 阻塞等待 `<-runCtx.Done()` 配合 `50ms` 超时断言记录 `TaskStatusTimeout` 且 `runCtx` 被取消；验证 `Engine.Stop()` 等待在途任务干净回收；执行 `go run ./scripts/check-go-quality.go` 确认 `no_ctx_call_under_lock`、`depguard` 零 `nib`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
