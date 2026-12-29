# 分片 023：`internal/replay` `ReplayHarness`、`FakeActionRunner` 与 `nerv { retire }` 退役闭环

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.5 & §5.2–§5.6 & §6.1–§6.2、[019-actor-gate-spec-and-tla.md](./019-actor-gate-spec-and-tla.md)–[022-replay-expr-evaluator.md](./022-replay-expr-evaluator.md)。
> **前置依赖**：Stage 1（`002`–`004` `protocol`/`spi`/`actorrt`/`relay`）、Stage 2（`015`–`018`）、Stage 3（`019`–`022`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 `019`–`021` 三大真实 Model-First Actor 与 `022` `ExprEvaluator` 装配为 **100% 离线、毫秒级、零网络、零 `time.Now()` 的确定性回放引擎 `ReplayHarness`**（`internal/replay`），完整贯通 Step 1 端到端闭环：

1. **独立单调逻辑时钟 `(SeqNo, LogicalNow)` 与 JSONL 事件/Tick 流（`jsonl.go`）**：严格分离采集器乱序 `EventEnvelope.ObservedAt` 与回放引擎单调逻辑时钟 `(SeqNo, LogicalNow)`（绝不假设跨采集器 `ObservedAt` 单调递增），支持 `event`（含 Claim-Check `PayloadRef` 按需水合与 SHA-256 校验）、`tick`（推进逻辑时钟触发到期提醒）与 `revoke`（模拟中途撤权）三类记录。
2. **可脚本化故障注入的 `FakeActionRunner`（`fake_runner.go`）**：实现 `spi.ActionRunner`（零网络 I/O、默认 `Kind() == "fake_local"`、可切换 `"nib"` 测本地 Fail-Closed），支持按 `OperationID` 或 `(Provider, ActionType, Attempt)` 注入成功、`409 Conflict`、`OutcomeLost`（传输错/未知）与多步 `Reconcile`（`Pending -> Succeeded/Failed`），并记录完整审计轨迹 `[]RecordedAction`。
3. **`ReplayHarness` 真实 Actor 编排与 `nerv { retire }` 退役墓碑（`harness.go`）**：在 `MemHarness` + `InMemoryBus(BusOptions{DisableWakeWait: true})` + `routingPublisher` 装饰器 + `NewTurnLockedInvoker` + 确定性 `LogicalReminderScheduler` 上挂载真实的 `GateActor`、`TimeoutActor` 与 `ReflexActor`（严禁绕过 Actor 直接调 `domain`！），采用排列无关的 `OperationID` 哈希与触发期/派发期分离的 `require.unchanged` 摘要比对，支持 `reflex.succeeded` 合成内部事件闭环与 `nerv { retire }` 退役墓碑，毫秒级完成 24 排列乱序收敛验收。

- **绝对禁止事项**：
  - **严禁**调用 `time.Now()`、随机数、网络 I/O 或导入任何 `nib` 包；
  - **严禁**绕过 `GateActor`/`TimeoutActor`/`ReflexActor` 直接手写 `domain` 归约逻辑来伪造回放结果（必须经真实 `*_actor.gen.go` 与 `InMemoryBus` 驱动，遵守 Probe 5 真实边界）；
  - **严禁**在持锁期间调用任何接受 `ctx` 的方法（遵守 `tmgocheck` `no_ctx_call_under_lock`）；
  - **严禁**在本分片创建 `cmd/nerv` 或 `internal/cli`（留给 `024`）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/replay/jsonl.go` | `replay` | `StreamRecordKind`、`StreamRecord`、`LoadStream(io.Reader)`（1 MiB 扫描器、行号错误、单调 `(SeqNo, LogicalNow)` 校验） |
| Create | `internal/replay/fake_runner.go` | `replay` | `RecordedAction`、`ScriptedStep`、`FakeActionRunner`（实现 `spi.ActionRunner`，线程安全、可故障注入、审计记录） |
| Create | `internal/replay/harness.go` | `replay` | `UnitStatus`、`ReplayConfig`、`ReplayReport`、`ErrMaxDrainStepsExceeded`、`ReplayHarness`（真实三大 Actor 编排、`routingPublisher`、`LogicalReminderScheduler`、静止栅栏与 `retire` 墓碑） |
| Create | `internal/replay/harness_test.go` | `replay_test` | 24 排列乱序收敛、v2.3 §5.2 超时/周期续报、§5.3 CAS 409/`dependency_changed`、§5.6 `retire` 自毁与 5 探针对抗矩阵 `TestReplayHarness_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/replay/jsonl.go`（独立逻辑时钟与流加载）

- **流记录格式**（严格 JSONL，每行 1 个独立 JSON 对象，允许空行）：
  ```go
  type StreamRecordKind string
  const (
      RecordEvent  StreamRecordKind = "event"
      RecordTick   StreamRecordKind = "tick"
      RecordRevoke StreamRecordKind = "revoke"
  )

  type StreamRecord struct {
      SeqNo      uint64                  `json:"-"` // LoadStream 分配的严格递增 1-based 序号
      Kind       StreamRecordKind        `json:"kind"`
      LogicalNow *time.Time              `json:"logical_now,omitempty"`
      AdvanceMS  int64                   `json:"advance_ms,omitempty"` // 仅 RecordTick 使用，必须 >= 0
      Event      *protocol.EventEnvelope `json:"event,omitempty"`      // 仅 RecordEvent 使用
      AuthzEpoch uint64                  `json:"authz_epoch,omitempty"` // 仅 RecordRevoke 使用，必须 > 0
  }
  ```
- `LoadStream(r io.Reader) ([]StreamRecord, error)`：
  - 使用 `bufio.Scanner` 并将最大行缓冲扩至 `1 << 20`（1 MiB），对每条非空行用 `json.NewDecoder` + `DisallowUnknownFields()` 解码并检验尾随 `io.EOF`（报错带 `line %d:`）；
  - `RecordEvent` 必须 `Event != nil` 且通过 `Event.Validate()`（允许乱序 `Event.ObservedAt`，绝不要求跨事件 `ObservedAt` 单调递增！）；
  - `RecordTick` 必须 `AdvanceMS > 0 || LogicalNow != nil` 且 `AdvanceMS >= 0`；
  - `RecordRevoke` 必须 `AuthzEpoch > 0`；任何未知 `Kind` 立即 fail-closed 返回错误。

### 3.2 `internal/replay/fake_runner.go`（`spi.ActionRunner` 故障注入桩）

- `RecordedAction`（纯值可序列化 DTO，切片零 `omitempty` 遵守 `dtoomitempty`）：
  ```go
  type RecordedAction struct {
      OperationID  string               `json:"operation_id"`
      Provider     string               `json:"provider"`
      ActionType   string               `json:"action_type"`
      Idempotency  spi.IdempotencyClass `json:"idempotency"`
      Execution    spi.ExecutionClass   `json:"execution"`
      Attempt      int                  `json:"attempt"`
      IsReconcile  bool                 `json:"is_reconcile"`
      PayloadJSON  []byte               `json:"payload_json"`
      Status       spi.ActionStatus     `json:"status"`
      RemoteRef    string               `json:"remote_ref,omitempty"`
      ErrorMessage string               `json:"error_message,omitempty"`
  }
  ```
- `ScriptedStep`：`{Status spi.ActionStatus, RemoteRef string, ErrorMessage string, TransportErr error}`；
- `FakeActionRunner`：
  - `NewFakeActionRunner(opts ...FakeRunnerOption) *FakeActionRunner`（默认 `kind = "fake_local"`，支持 `WithRunnerKind(kind)`、`WithExecuteScript(key, ...ScriptedStep)`、`WithReconcileScript(key, ...ScriptedStep)`，其中 `key` 优先匹配 `OperationID`，回退匹配 `Provider + "." + ActionType`）；
  - 默认无脚本时返回 `ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded, RemoteRef: "fake:" + req.Causal.OperationID}`；
  - 每次 `Execute`/`Reconcile` 在 `sync.Mutex` 下消费对应脚本队列（超出脚本长度复用末项），记录 `RecordedAction` 深拷贝，提供 `Recorded() []RecordedAction` 只读克隆查询。

### 3.3 `internal/replay/harness.go`（真实 Actor 装配、`routingPublisher`、`LogicalReminderScheduler` 与 `retire`）

- **错误、配置与报告**（全部切片/map 均须初始化为非 `nil` 且零 `omitempty`）：
  ```go
  var ErrMaxDrainStepsExceeded = errors.New("replay: max drain steps exceeded")

  type UnitStatus string
  const (
      UnitActive   UnitStatus = "ACTIVE"
      UnitResolved UnitStatus = "RESOLVED"
  )

  type ReplayConfig struct {
      Plan          *lang.CompiledPlan
      Runner        spi.ActionRunner // nil 时默认 NewFakeActionRunner()；任意自定义 Runner 均由内部 recordingRunner 包装以填充 ReplayReport.Actions
      Blobs         spi.BlobStore    // 可选；流含 PayloadRef 时必传
      AuthzEpoch    uint64           // 0 时默认 1
      StartAt       time.Time        // 零值时取首条记录的 LogicalNow / ObservedAt（均无则回退固定纪元 2026-01-01T00:00:00Z）
      MaxDrainSteps int              // 0 时默认 10000，超限返回 ErrMaxDrainStepsExceeded
  }

  type ReplayReport struct {
      PlanRevision    string                                             `json:"plan_revision"`
      UnitStatus      UnitStatus                                         `json:"unit_status"`
      RetireReason    string                                             `json:"retire_reason,omitempty"`
      EventsProcessed int                                                `json:"events_processed"`
      TicksProcessed  int                                                `json:"ticks_processed"`
      GateStates      map[string]map[string]gatedomain.GateState         `json:"gate_states"`
      TimeoutPhases   map[string]map[string]timeoutdomain.TimeoutPhase   `json:"timeout_phases"`
      ReflexPhases    map[string]map[string]reflexdomain.ReflexPhase     `json:"reflex_phases"`
      Actions         []RecordedAction                                   `json:"actions"`
      Warnings        []string                                           `json:"warnings"`
  }
  ```
- **独立逻辑时钟推进规则**：
  - `RecordEvent`：若 `rec.LogicalNow != nil`，校验 `!rec.LogicalNow.Before(h.logicalNow)` 后推进；否则置 `if ev.ObservedAt.After(h.logicalNow) { h.logicalNow = ev.ObservedAt.UTC() }`（绝不回退！若 `h.logicalNow.IsZero()` 则取 `ev.ObservedAt.UTC()`）；
  - `RecordTick`：若 `rec.LogicalNow != nil` 校验不回退并推进；若 `rec.AdvanceMS > 0` 推进 `h.logicalNow = h.logicalNow.Add(time.Duration(rec.AdvanceMS) * time.Millisecond)`。
- **`routingPublisher` + `InMemoryBus(DisableWakeWait: true)` + 静止栅栏**：
  - `InMemoryBus` 必须以 `relay.BusOptions{DisableWakeWait: true}` 构造（避免默认 `10ms` 延迟击穿 24 排列 `< 100ms` 预算）；
  - 构造薄 `protocol.Publisher` 装饰器 `routingPublisher` 包装 `InMemoryBus`：在 `PublishOutbox(ctx, env)` 转发前克隆 `env`，将其 `SourceActorID`、`Boundary` 与 `OperationID` 注入克隆载荷（不改动 `Seq`/`SourceActorType`/`SourceActorID` 以完整保留 `AckOutbox` 语义），并递增在途工作计数；在 `ActorInvoker` 包装层完成回调后递减计数，形成**确定性静止栅栏（quiescence barrier）**，每步排空均等待 `InMemoryBus` 全部在途 Outbox/Wake 协程收敛后再推进下一排空步/提醒/记录（超 `MaxDrainSteps` 返回 `ErrMaxDrainStepsExceeded`）；
  - `ReplayHarness` 的 `ActorInvoker`（经 `relay.NewTurnLockedInvoker` 包装）：
    - 收到 `("reflex", dispatchToken, "EvaluateAndDispatch")`：从待派发表取出触发期快照（含 `SourceGate`/`SourceTimeout`、`Key`、`RisingPins`、`TriggerSeq` 与**触发期捕获的 `ExpectedDigests`**），按 `reflex.Address` 字典序扇出至全部匹配 `OnExpr` 且 `EvalReflexWhen == true` 的 `PlanExternalNode`（`Kind == BlockReflex`）：
      - **排列无关的确定性 `OperationID`**：`sha256(planRev + "|" + reflexAddr + "|" + key + "|" + triggerEdgeKey + "|" + triggerSeq)`（`gate` 边沿为 `gateAddr + "." + pin + "#" + risingCount`；`timeout` 到期为 `timeoutAddr + ".expired#" + fireCount`；直连事件为 `eventID`），确保 24 排列下 `OperationID`、`RemoteRef` 与 `Actions` 100% 字节级一致！
      - **触发期 vs 派发期 `require.unchanged` 分离重验**：以触发期快照作为 `ExpectedDigests`，以派发时刻最新 `GateSnapshot` 现场调用 `eval.EvalReflexRequire` 得到 `ConditionMet` 与 `CurrentDigests`，构造完整 `ReflexDispatchReq` 调用真实 `ReflexActor.EvaluateAndDispatch`（按 `reflexAddr -> key` 记录 `ReflexPhases`），全扇出完成后返回 `nil` 使 `RelayBus` 回传 `AckOK`；
    - 收到 `("gate", "downstream", "ApplyEvent")`：从 `routingPublisher` 注入的 `SourceActorID` 元数据解析出 `(reflexAddr, key)`，将合成内部事件（`SignalType: "reflex"`, `SignalName: reflexAddr + ".succeeded"`, `ResourceKey: key`, `ObservedAt: h.logicalNow`）压入本步内部队列并返回 `nil`（触发 `AckOK`）。
- **`LogicalReminderScheduler`（受 `sync.Mutex` 保护，锁内零 `ctx` 调用）**：
  - `Schedule(ctx, actorType, actorID, name, ttl)` 按唯一键 `(actorType, actorID, name)` **覆盖更新（upsert）**，`Cancel` 幂等删除该键；
  - 当 `name == timeout.TimeoutDueReminder` 时，在**无锁状态下**只读 `MemHarness.State(actorID)` 的 `timeout.KeyTimeoutDomainState` 获取 `st.Generation` 与 `st.NextFireAt`：捕获 **`TickGen = st.Generation`**（保真代数围栏！）并设 **`DueAt = *st.NextFireAt`**（非 `nil` 时，否则回退 `h.logicalNow.Add(ttl)`，彻底避免 `020` `RearmRepeat` 的 `DefaultRepeatReminderTTL = 1s` 误吞 `repeat_every` 周期！）；
  - 每次时钟推进或排空时按 `(DueAt, actorType, actorID, name)` 字典序弹出所有 `DueAt <= h.logicalNow` 的提醒：
    - `TimeoutDueReminder` → 调用 `TimeoutActor.OnTick`（传入捕获的 `TickGen` 与 `h.logicalNow`）；
    - `ReflexRetryReminder` → 调用 `ReflexActor.DispatchReminder(ctx, ReflexRetryReminder)`；
    - `DefaultAckReminderName` → 调用对应 Actor 的 `DispatchReminder(ctx, DefaultAckReminderName)`。
- **事件水合、`Gate`/`Timeout` 推进与 `nerv { retire }` 退役**：
  1. 若 `h.unitStatus == UnitResolved`，后续外部 `RecordEvent` 静默忽略（零新动作！）；若 `len(ev.Payload) == 0 && ev.PayloadRef != ""`，经 `h.blobs.Get(ctx, ev.PayloadRef)` 水合并重算 `"sha256:" + hex(sha256(bytes))` 校验与 `ev.PayloadRef` 严格一致（缺 `Blobs` 或摘要不匹配立即 fail-closed 返回错误）；
  2. 路由至匹配 `GateActor` 执行 `ApplyEvent`（`rising` 时同步快照 `ExpectedDigests` 存入待派发表）→ 同步关联 `TimeoutActor`（`EvalTimeoutWhile` 驱动 `Arm`/`Disarm`，将 `ErrPreconditionFailed` 视为幂等无变化）；
  3. 每条事件（含 `reflex.succeeded` 合成事件）后按序评估 `plan.RetireRules`：命中即置 `UnitStatus = UnitResolved`、`RetireReason = rule.Reason`、`h.authzEpoch++`，对全部已实例化 `TimeoutActor`（`Revoke`）与 `ReflexActor`（`OnRevoke`）下发撤权并完成排空循环（吸收在途回执、零新写动作！）；
  4. `RecordRevoke`：校验 `rec.AuthzEpoch >= h.authzEpoch`，推进 `h.authzEpoch` 并向全部已实例化 `TimeoutActor`/`ReflexActor` 下发撤权。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，单测 `< 10ms`）

`internal/replay/harness_test.go`（含核心端到端测试与 `TestReplayHarness_Adversarial`，顶部映射 Probe 1–5）：

1. **24 排列全量乱序收敛端到端验证（v2.3 §5.5，Probe 1 & 5）**：
   - 经真实 `lang.CompileDir` 编译 v2.3 §5.5 四路事件规则，将 4 条乱序 `EventEnvelope` 生成全部 **`4! = 24` 种排列**，分别跑完完整 `ReplayHarness.Run`（真实 `GateActor` + `TimeoutActor` + `ReflexActor` + `InMemoryBus`），断言 24 次 `ReplayReport` 的最终 `GateStates`、`TimeoutPhases`、`ReflexPhases` 与 `Actions`（含排列无关的 `OperationID` 与 `RemoteRef`！）**100% 完全一致**，且总耗时 `< 100ms`！
2. **超时报警、震荡清零与 `repeat_every` 周期续报（v2.3 §5.2，Probe 1 & 3）**：
   - 投递 `started` → `tick(+10m)`（零动作）→ `terminal`（撤防清零）→ `tick(+60m)`（零幽灵报警）；
   - 另起实例配置 `after = 30m` + `repeat_every = 12h`：投递 `started` → `tick(+31m)` 触发首次报警并经 `RearmRepeat` 按 `NextFireAt` 续挂 → `tick(+1h)`（未到 12h，零重复报警）→ `tick(+12h)` 精准触发第二次周期报警并产出 `reflex.succeeded`。
3. **CAS `409`、`require.unchanged` 变更拦截、`OutcomeLost` 对账、`non_replayable` 与本地 Fail-Closed（v2.3 §5.3，Probe 2, 3 & 4）**：
   - `FakeActionRunner` 注入 `409 Conflict` → `reflexdomain.PhaseAborted`；
   - 触发期与派发期之间插入 `head_sha` 变更 → Level 3 `require.unchanged` 精准中止于 `reflexdomain.PhaseAborted`（`dependency_changed`，零调用 `Runner.Execute`）；
   - 注入 `OutcomeLost` + `Reconcile(Pending -> Succeeded)` + `tick` 推进 `ReflexRetryReminder` → 最终收敛 `reflexdomain.PhaseSucceeded`；
   - `non_replayable` 遇 `OutcomeLost` 必停 `reflexdomain.PhaseUnknown`；`ExecutionComplexOffload` 在默认 `"fake_local"` 下经 `spi.RequireLocalSafe` Fail-Closed 收敛 `reflexdomain.PhaseManualReview`。
4. **声明式 `nerv { retire }` 自毁、撤权与 Claim-Check 水合（v2.3 §5.6，Probe 2, 4 & 5）**：
   - 触发 `reflex.succeeded` 命中 `retire` 规则 → 断言 `UnitStatus == UnitResolved`、`RetireReason` 精确匹配、活跃 `TimeoutActor` 转 **`timeoutdomain.PhaseRevoked`**、此后追加的 `event`/`tick` 产生 **0 新动作**；
   - 验证 `PayloadRef` 通过内存 `BlobStore` 正确水合并校验 SHA-256，缺失 `BlobStore` 或摘要篡改 fail-closed 报错；验证 `LoadStream` 拦截非法行号 JSON、回退 `LogicalNow` 与负数 `AdvanceMS`。
5. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认全部通过且 `< 30s`。
