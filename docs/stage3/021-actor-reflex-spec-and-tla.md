# 分片 021：`ReflexActor` Model-First 规约、双端代码生成与 TLC 形式化证明

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.5 & §3.4 & §6.1、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md)、[../stage1/006-specgen-ir-parser-and-validator.md](../stage1/006-specgen-ir-parser-and-validator.md)–[009](../stage1/009-specgen-tla-codegen-and-formal-tests.md) 以及 [../stage2/018-domain-reflex-guard-kernel.md](../stage2/018-domain-reflex-guard-kernel.md)。
> **前置依赖**：Stage 1（`002`–`009` `spi`/`actorrt`/`relay`/`specgen`/`tlcrunner`）、Stage 2（`018` `internal/actor/reflex/domain`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 Stage 2 的纯领域副作用守卫内核 `internal/actor/reflex/domain` 封装为 **Model-First 受控 Actor（`ReflexActor`）**，通过 `tools/specgen` 同源生成生产 Go 代码与 TLA+ 模型，并经真实 `tlc2.TLC` 锁定到 `verification/tla/generated/proofs.lock.json`：

1. **`contracts/actors/reflex_spec.go`**：声明 `//nerv:actor Reflex` 控制协议（结合 `dom` 领域句柄与 `fx` 副作用句柄，每个动作最多 1 个非 `EffectsCall` 尾切分点，100% 兼容冻结 `006`/`007`/`009` 语义，零 `SingleFlight` 自唤醒竞态），覆盖 `EvaluateAndDispatch`（三级 `require` 重验、重复投递幂等返回 `AckOK`）、`RunStep`（`SingleFlight` + 顶层 `CutEffectsCall` 在**无回合锁**状态下按当前 `Phase` 执行 `ActionRunner.Execute` 或只读 `Reconcile`，在途回执 100% 吸收、`non_replayable` 必停 `ReflexUnknown`、成功同回合原子 `Emit` `.succeeded`、需重试或继续对账时顶层 `ScheduleReminder(ReflexRetryReminder, DefaultReflexRetryTTL)` 续跑）与 `OnRevoke`（置 `Revoked = true` 且绝不覆盖在途 `Phase`）。
2. **薄适配器 + 同源双生成产物**：实现 `internal/actor/gen/reflex/adapter.go`（位于 `**/domain` 之外，合法桥接 `internal/actor/reflex/domain` 与 `internal/spi.ActionRunner`；零内存可变字段，经共享 `actorrt.StateManager` 暂存 `KeyReflexDomainState = "nerv:reflex:domain"`，由 `a.rt.SaveAtomic` 与 `KeyActorEnvelope` 在同一事务原子提交/回滚；非 `nib` 执行器调用前强制执行 `spi.RequireLocalSafe` Fail-Closed），生成 `reflex_actor.gen.go` 与 `verification/tla/generated/Reflex.{tla,cfg}` 并写入 `proofs.lock.json`。
3. **行为闭环与正/负控形式化验证**：在 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 上验证三级 `require` 阻断、`SingleFlight` 锁外 `EffectsCall`、撤权零新动作 + 在途回执 100% 吸收、三档幂等（`idempotent` 重试、`reconcilable` 对账与 `StillPending` 提醒续跑、`non_replayable` 停 `UNKNOWN`）、`409 Conflict` 中止与双键回滚；在 `//go:build formal` 下验证 `VerifyCached` 0s 缓存命中与负控变异阻断。

- **绝对禁止事项**：
  - **严禁**手改生成文件 `reflex_actor.gen.go` 或 `Reflex.{tla,cfg}`；
  - **严禁**在 `internal/actor/reflex/domain` 中导入 `internal/spi`（必须仅在 `internal/actor/gen/reflex/adapter.go` 桥接）；
  - **严禁**把 `Attempt uint64` 等无界计数器放进 `ReflexControl`（仅存于 `domain.ReflexState`，避免 TLA+ `TypeOK` 溢出）；
  - **严禁**在 `if`/`switch` 内嵌套 `EffectsCall`/`WakeSelf`/`ScheduleReminder`（遵守 `[SPEC006]`）或在 `adapter.go` 中直接调用 `State.Save`。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `contracts/actors/reflex_spec.go` | `actors` | `//nerv:actor Reflex` 规约（`ReflexControl`、`EvaluateAndDispatch`/`RunStep`/`OnRevoke`、不变量与活性） |
| Create | `internal/actor/gen/reflex/reflex_actor.gen.go` | `reflex` | 由 `tools/specgen` 生成的零反射 `ReflexActor`（含 `SingleFlight`、`turnSem` 锁外 `EffectsCall` 切分） |
| Create | `internal/actor/gen/reflex/adapter.go` | `reflex` | 极薄 `ReflexDomainAdapter` + `ReflexEffectsAdapter`：桥接 `reflex/domain`、`KeyReflexDomainState` 与 `spi.ActionRunner` |
| Create | `internal/actor/gen/reflex/reflex_actor_test.go` | `reflex_test` | Tier 1 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 闭环测试与 5 探针对抗矩阵 `TestReflexActor_Adversarial` |
| Create | `internal/actor/gen/reflex/reflex_formal_test.go` | `reflex_test` | `//go:build formal` 正向 `VerifyCached` 证明 + `NegativeControl` 变异阻断测试 |
| Create | `verification/tla/generated/Reflex.tla` | — | 由 `tools/specgen` 生成的 `Reflex` TLA+ 模型 |
| Create | `verification/tla/generated/Reflex.cfg` | — | 由 `tools/specgen` 生成的 `Reflex` TLC 配置 |
| Create/Modify | `verification/tla/generated/proofs.lock.json` | — | 由 `scripts/verify-tla.go --write` 写入/更新 `Reflex` 证明指纹 |

---

## 3. 保姆级实现细则

### 3.1 `contracts/actors/reflex_spec.go` 控制状态机与非空洞 TLA+ 性质

- 常量：`const ReflexRetryReminder = "reflex_retry"`（区别于 `actorrt.DefaultAckReminderName`，满足 `[SPEC005]`）、`const DefaultReflexRetryTTL = time.Second`。
- **控制结构体 `ReflexControl`**（全部有限域，零无界计数器）：
  - `Phase ReflexPhase`（`//tla:default ReflexIdle`，枚举：`ReflexIdle = "IDLE"`、`ReflexDispatched = "DISPATCHED"`、`ReflexUnknown = "UNKNOWN"`、`ReflexReconciling = "RECONCILING"`、`ReflexSucceeded = "SUCCEEDED"`、`ReflexAborted = "ABORTED"`、`ReflexManualReview = "MANUAL_REVIEW"`）；
  - `Mode ReflexIdempotencyMode`（`//tla:default ReflexModeNonReplayable`，fail-closed 默认值；枚举：`ReflexModeIdempotent = "idempotent"`、`ReflexModeReconcilable = "reconcilable"`、`ReflexModeNonReplayable = "non_replayable"`）；
  - `Revoked bool`（是否已撤权）；
  - `StartedExecuteWhileRevoked bool`（记录是否在已撤权状态下启动过新的外部 `Execute`，供非空洞安全不变量检验）。
- **三大动作（全部切分点位于顶层，每动作最多 1 个非 `EffectsCall` 尾切分点，100% 满足 `[SPEC001]`–`[SPEC007]`；`switch` 分支内早退 `StmtReturn` 遵循 `007`/`009` 在返回前提交 `SaveAtomic` + `FlushHeadOutbox` 并跳过后续尾切分点的契约）**：
  1. `//nerv:rpc` `EvaluateAndDispatch(req ReflexDispatchReq) (ReflexDispatchResp, error)`：
     - **不加顶层 `s.Require(s.ctrl.Phase == ReflexIdle)`**（确保上游 `RelayBus` at-least-once 重复投递进入 `OutcomeDispatchNoOp` 幂等返回 `AckOK`，不致无限重试！）；
     - `switch actorspec.EvalResp(s.dom.EvalDispatch(req))` 穷举 5 分支（枚举区分三档幂等，无需在 TLA+ 中量化无界 `req`）：
       - `OutcomeDispatchIdempotent`：`s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)`，置 `Phase = ReflexDispatched`、`Mode = ReflexModeIdempotent`；
       - `OutcomeDispatchReconcilable`：`s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)`，置 `Phase = ReflexDispatched`、`Mode = ReflexModeReconcilable`；
       - `OutcomeDispatchNonReplayable`：`s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)`，置 `Phase = ReflexDispatched`、`Mode = ReflexModeNonReplayable`；
       - `OutcomeDispatchAborted`：`s.BranchRequire(s.ctrl.Phase == ReflexIdle)`，置 `Phase = ReflexAborted`，`return actorspec.DomainResp[ReflexDispatchResp](), nil`；
       - `OutcomeDispatchNoOp`：`s.BranchRequire(s.ctrl.Phase != ReflexIdle)`，`return actorspec.DomainResp[ReflexDispatchResp](), nil`；
     - 唯一顶层切分点：`s.WakeSelf("RunStep", "dispatch")` → 纯返回尾 Stage `return actorspec.DomainResp[ReflexDispatchResp](), nil`（遵循 `007`/`009` 方法级 `domResp` 提升与 TLA+ 省略契约）。
  2. `//nerv:trigger=wake` + `//nerv:reminder=reflex_retry` `RunStep() error`（`SingleFlight` + `CutEffectsCall`）：
     - **Stage 0（回合内预检 + 释放 `turnSem` 调用外部 `Step`）**：
       - `s.SingleFlight()`（首条语句，满足 `[SPEC004]`）；
       - `s.Require((s.ctrl.Phase == ReflexDispatched && !s.ctrl.Revoked) || s.ctrl.Phase == ReflexReconciling)`（撤权后严禁启动新 `Execute`，但已入 `ReflexReconciling` 的只读对账**必须照常执行防失忆**！）；
       - `if s.ctrl.Phase == ReflexDispatched { s.ctrl.StartedExecuteWhileRevoked = s.ctrl.Revoked }`（不含切分点，满足 `[SPEC006]`）；
       - 顶层切分点：`stepRes := s.fx.Step()`（锁外执行！期间允许 `OnRevoke` 到达）；
     - **Stage 1（重新获取 `turnSem` + `Load`，100% 吸收在途回执/对账结果）**：
       - `s.Require(s.ctrl.Phase == ReflexDispatched || s.ctrl.Phase == ReflexReconciling)`（满足 `[SPEC004]` 续跑首条 `Require`，**刻意不检查 `!s.ctrl.Revoked`** 以保证撤权期间在途回执 100% 被吸收！）；
       - `switch actorspec.Eval(s.dom.ApplyStep(stepRes))` 穷举 7 分支（满足 `[SPEC003]`）：
         - `OutcomeStepSucceeded`：`Phase = ReflexSucceeded`，`s.Emit("reflex_to_downstream", "gate", "downstream", "ApplyEvent", "event_kind", "reflex.succeeded")`，`return nil`；
         - `OutcomeStepConflict`：`Phase = ReflexAborted`，`return nil`；
         - `OutcomeStepFatalOrManual`：`Phase = ReflexManualReview`，`return nil`；
         - `OutcomeStepUnknown`：`s.BranchRequire(s.ctrl.Phase == ReflexDispatched && s.ctrl.Mode == ReflexModeNonReplayable)`，`Phase = ReflexUnknown`，`return nil`；
         - `OutcomeStepAbortedRevoked`：`s.BranchRequire(s.ctrl.Revoked)`，`Phase = ReflexAborted`，`return nil`；
         - `OutcomeStepRetryExecute`：`s.BranchRequire(!s.ctrl.Revoked && ((s.ctrl.Phase == ReflexDispatched && s.ctrl.Mode == ReflexModeIdempotent) || (s.ctrl.Phase == ReflexReconciling && s.ctrl.Mode == ReflexModeReconcilable)))`，`Phase = ReflexDispatched`（落入下方 `ScheduleReminder` 续跑）；
         - `OutcomeStepContinueReconcile`：`s.BranchRequire((s.ctrl.Phase == ReflexReconciling && s.ctrl.Mode != ReflexModeNonReplayable) || s.ctrl.Mode == ReflexModeReconcilable || (s.ctrl.Mode == ReflexModeIdempotent && s.ctrl.Revoked))`，`Phase = ReflexReconciling`（涵盖 `OutcomeLost` 首次转对账与 `ReconcileStillPending` 续跑，落入下方 `ScheduleReminder` 续跑）；
       - 唯一非 `EffectsCall` 顶层尾切分点：`s.ScheduleReminder(ReflexRetryReminder, DefaultReflexRetryTTL)`（彻底消除 `SingleFlight` 自唤醒竞态与 `StillPending` 搁浅，并让 TLA+ `FireReminder` 真实可达！）。
  3. `//nerv:rpc` `OnRevoke(req ReflexRevokeReq) (ReflexRevokeResp, error)`：
     - `switch actorspec.EvalResp(s.dom.EvalRevoke(req))` 穷举 `OutcomeRevoked`（置 `s.ctrl.Revoked = true`，**绝不覆盖 `s.ctrl.Phase`**，`return actorspec.DomainResp[ReflexRevokeResp](), nil`）与 `OutcomeRevokeNoOp`（`return actorspec.DomainResp[ReflexRevokeResp](), nil`）。
- **必验非空洞单状态 TLA+ 性质**（状态空间目标 `<= 40,000` states）：
  - `//tla:invariant` `Inv_RevokedNeverStartsNewExecute`：`!s.ctrl.StartedExecuteWhileRevoked`（若变异移除 `RunStep` Stage 0 的 `&& !s.ctrl.Revoked` 护卫，TLC 走 `EvaluateAndDispatch -> OnRevoke -> RunStep_S0` 立刻捕获违例！）；
  - `//tla:invariant` `Inv_NonReplayableNeverReconciles`：`actorspec.Implies(s.ctrl.Mode == ReflexModeNonReplayable, s.ctrl.Phase != ReflexReconciling)`；
  - `//tla:invariant` `Inv_UnknownOnlyForNonReplayable`：`actorspec.Implies(s.ctrl.Phase == ReflexUnknown, s.ctrl.Mode == ReflexModeNonReplayable)`；
  - `//tla:liveness` `Live_OutboxDrains`：`actorspec.OutboxEmpty()`；
  - 自动内置 `TypeOK` 与 `OutboxAckReminderInvariant`。

### 3.2 `internal/actor/gen/reflex/adapter.go`（零内存可变态 + `spi.ActionRunner` 精确映射）

- 定义 `const KeyReflexDomainState = "nerv:reflex:domain"`、持久化结构体 `PersistedReflexDomain { State domain.ReflexState; ActionSpec spi.ActionRequest }`，以及冻结单值传输结构体 `StepResult { IsReconcile bool; Receipt domain.ReceiptInput; Reconcile domain.ReconcileInput }`。
- **`ReflexDomainAdapter`**（零内存可变字段，持有只读 `State actorrt.StateManager` 与 `LogicalNow func() time.Time`，**绝不调用 `time.Now()` 或 `State.Save`**）：
  - `ReflexActorConfig` 必须设 **`SkipUnchangedSave: false`**；
  - `EvalDispatch` 委托 `018` `domain.EvaluateAndDispatch`，暂存 `PersistedReflexDomain`（含 `ActionSpec`）；
  - `ApplyStep(res StepResult)`：若 `!res.IsReconcile` 委托 `domain.OnReceipt(cur, res.Receipt, logicalNow)`，若 `res.IsReconcile` 委托 `domain.OnReconcileResult(cur, res.Reconcile, logicalNow)`，将 `domain.ReflexDecision` 精确映射为 7 个 `ReflexStepOutcome` 枚举并经 `State.Set(context.Background(), KeyReflexDomainState, next)` 暂存；
  - `EvalRevoke` 委托 `domain.OnRevoke` 并暂存 `KeyReflexDomainState`，所有提交/回滚均由 `a.rt.SaveAtomic` 与 `KeyActorEnvelope` 同事务原子完成。
- **`ReflexEffectsAdapter`**（零内存可变字段，持有只读 `State actorrt.StateManager` 与 `Runner spi.ActionRunner`）：
  - 冻结签名：**`func (e *ReflexEffectsAdapter) Step(ctx context.Context) StepResult`**（单值返回、不返回 Go `error`，保证 `RunStep` 始终进入 Stage 1 持久化领域终态而绝不卡死在 `ReflexDispatched`！）；
  - **当 `persisted.State.Phase == domain.PhaseDispatched`（执行 `Runner.Execute`）**：
    1. 若 `Runner.Kind() != "nib"` 且 `spi.RequireLocalSafe(persisted.ActionSpec.Execution) != nil`，直接返回 `StepResult{IsReconcile: false, Receipt: domain.ReceiptInput{OperationID: persisted.State.OperationID, Outcome: domain.OutcomeFatalError, ErrorMessage: spi.ErrNibRequired.Error()}}`（Fail-Closed 转入 `ReflexManualReview`）；
    2. 调用 `rcpt, err := Runner.Execute(ctx, persisted.ActionSpec)`，按确定性映射表转为 `domain.ReceiptOutcome`：
       - `err != nil` → `domain.OutcomeLost`（无法排除远端已生效，交由三档幂等决定重试/对账/停 `UNKNOWN`）；
       - `spi.ActionStatusSucceeded` → `domain.OutcomeSucceeded`；
       - `spi.ActionStatusConflict` → `domain.OutcomeConflict`；
       - `spi.ActionStatusFailed` → `domain.OutcomeFatalError`；
       - `spi.ActionStatusPending` / `spi.ActionStatusUnknown` / 未知枚举 → `domain.OutcomeLost`。
  - **当 `persisted.State.Phase == domain.PhaseReconciling`（执行只读 `Runner.Reconcile`）**：
    - 调用 `rcpt, err := Runner.Reconcile(ctx, persisted.State.OperationID, persisted.State.RemoteRef)`，按确定性映射表转为 `domain.ReconcileOutcome`：
      - `err != nil` → `domain.ReconcileStillPending`（触发 `ReflexRetryReminder` 续跑对账）；
      - `spi.ActionStatusSucceeded` → `domain.ReconcileConfirmedSucceeded`；
      - `spi.ActionStatusFailed` / `spi.ActionStatusConflict` → `domain.ReconcileConfirmedNotExecuted`；
      - `spi.ActionStatusPending` → `domain.ReconcileStillPending`；
      - `spi.ActionStatusUnknown` / 未知枚举 → `domain.ReconcileIndeterminate`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actor/gen/reflex/reflex_actor_test.go`（含 `TestReflexActor_Adversarial`，顶部映射 Probe 1–5）**：
   - **三级 `require` 重验 + 幂等重投 `AckOK` + `SingleFlight` 锁外 `EffectsCall` + 成功 `Emit`（Probe 1 & 2）**：验证 `require` 失败中止于 `ReflexAborted` 且零调用 `Runner.Execute`；重复投递 `EvaluateAndDispatch` 进入 `OutcomeDispatchNoOp` 返回 `nil`（`AckOK`）；通过后触发 `RunStep`，阻塞 `Runner.Execute` 期间验证并发 `OnRevoke` 可立即获取 `turnSem` 完成（证明 `EffectsCall` 绝不持锁！），解除阻塞后在途回执 `OutcomeSucceeded` **100% 被吸收**，转入 `ReflexSucceeded` 并同回合原子 `Emit` `BoundaryReflexToDownstream` 经 `InMemoryBus` 完成 `AckOutbox`；
   - **撤权零新动作 + 撤权后失联只读对账与 `StillPending` 续跑（Probe 1 & 3）**：`OnRevoke` 后调用 `EvaluateAndDispatch` 返回 `ReflexAborted` 且零调用 `Runner.Execute`；`ModeIdempotent`/`ModeReconcilable` 在途遇 `OutcomeLost` 且已撤权时转入 `ReflexReconciling` 并调度 `ReflexRetryReminder`，首次对账返回 `ActionStatusPending` 触发再次调度 `ReflexRetryReminder`（零搁浅！），随后回报 `ActionStatusFailed` 中止于 `ReflexAborted`（绝不补发！），回报 `ActionStatusSucceeded` 转入 `ReflexSucceeded`；
   - **三档幂等、`409 Conflict`、`non_replayable` 必停 `UNKNOWN` 与本地 Fail-Closed（Probe 2 & 3）**：`ModeIdempotent` 未撤权遇 `OutcomeLost` 调度 `ReflexRetryReminder` 自动重试；`ModeReconcilable` 遇 `ActionStatusConflict` 中止于 `ReflexAborted`；`ModeNonReplayable` 遇 `OutcomeLost` 必停于 `ReflexUnknown` 且零调用 `Reconcile`/重试；非 `nib` 执行器收到 `ExecutionComplexOffload` 经 `spi.RequireLocalSafe` 返回 `OutcomeFatalError` 并收敛至 `ReflexManualReview`；
   - **双键原子回滚 + SQLite 冷重启与 JSON `Invoke` 真实边界（Probe 4 & 5）**：`FailNextSave` 验证 `ReflexControl` 与 `KeyReflexDomainState` 同时回滚；经 `Invoke` JSON 路由与 `SQLiteStateManager` 冷重启后完整恢复 `ReflexControl`、`domain.ReflexState`（含 `Attempt`/`RemoteRef`）与未消账 Outbox。
2. **`internal/actor/gen/reflex/reflex_formal_test.go`（`//go:build formal`）**：
   - 正向 `TestReflexActor_Formal_TLC`：调用 `tlcrunner.VerifyCached` 验证 `Reflex.tla`/`Reflex.cfg` 命中 `proofs.lock.json` 0s 跳过（通过 `tools/formallock`）；
   - 负控 `TestReflexActor_NegativeControl_ExecuteWhileRevoked`：变异 `Reflex.tla` 移除 `RunStep` Stage 0 的 `&& !Revoked` 护卫，断言真实 TLC 捕获 `Inv_RevokedNeverStartsNewExecute` 违例。
3. **全局质检收口**：执行 `go run ./scripts/verify-tla.go --write`，再执行 `go run ./scripts/check-go-quality.go --full`，确认全部通过且热态二次运行 `Gate`/`Timeout`/`Reflex` 三大证明均 **0s 跳过**、总耗时 `< 30s`。
