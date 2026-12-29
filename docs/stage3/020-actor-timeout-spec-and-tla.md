# 分片 020：`TimeoutActor` Model-First 规约、双端代码生成与 TLC 形式化证明

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §6.1、[../stage1/006-specgen-ir-parser-and-validator.md](../stage1/006-specgen-ir-parser-and-validator.md)–[009](../stage1/009-specgen-tla-codegen-and-formal-tests.md) 以及 [../stage2/017-domain-timeout-kernel.md](../stage2/017-domain-timeout-kernel.md)。
> **前置依赖**：Stage 1（`003`–`009` `actorrt`/`relay`/`specgen`/`tlcrunner`）、Stage 2（`017` `internal/actor/timeout/domain`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 Stage 2 的纯领域超时守卫内核 `internal/actor/timeout/domain` 封装为 **Model-First 受控 Actor（`TimeoutActor`）**，通过 `tools/specgen` 同源生成生产 Go 代码与 TLA+ 模型，并经真实 `tlc2.TLC` 锁定到 `verification/tla/generated/proofs.lock.json`：

1. **`contracts/actors/timeout_spec.go`**：声明 `//nerv:actor Timeout` 控制协议（所有 `ScheduleReminder`/`CancelReminder`/`WakeSelf` 切分点均位于动作顶层，100% 遵守 `[SPEC006]`），覆盖 `Arm`（`while=true` 武装并顶层挂起 `"timeout_due"` 提醒）、`Disarm`（`while=false` 当场清零并顶层取消 `"timeout_due"`）、`OnTick`（验证代数围栏，拦截滞后幽灵 Tick，到期同回合原子 `Emit` `.expired` 到 Outbox，周期模式经顶层 `WakeSelf("RearmRepeat")` 续挂）、`RearmRepeat`（`//nerv:trigger=wake` 周期续挂）与 `Revoke`（撤权进入终态并取消提醒）。
2. **薄适配器 + 同源双生成产物**：实现 `internal/actor/gen/timeout/adapter.go`（零内存可变字段，经共享 `actorrt.StateManager` 暂存 `KeyTimeoutDomainState = "nerv:timeout:domain"`，由 `a.rt.SaveAtomic` 与 `KeyActorEnvelope` 在同一事务中原子提交、失败一并回滚），生成 `timeout_actor.gen.go` 与 `verification/tla/generated/Timeout.{tla,cfg}` 并写入 `proofs.lock.json`。
3. **行为闭环与正/负控形式化验证**：在 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 上验证 `true -> false -> true` 震荡零幽灵报警、周期续报、撤权终止与双键回滚；在 `//go:build formal` 下验证 `VerifyCached` 0s 缓存命中与负控变异阻断。

- **绝对禁止事项**：
  - **严禁**手改生成文件 `timeout_actor.gen.go` 或 `Timeout.{tla,cfg}`；
  - **严禁**在 `if`/`switch` 内部嵌套 `ScheduleReminder`/`CancelReminder`/`WakeSelf`（遵守 `[SPEC006]`）；
  - **严禁**把业务提醒名设为 `actorrt.DefaultAckReminderName`（遵守 `[SPEC005]`，固定使用 `"timeout_due"`）；
  - **严禁**在 `adapter.go` 中直接调用 `State.Save`。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `contracts/actors/timeout_spec.go` | `actors` | `//nerv:actor Timeout` 规约（`TimeoutControl`、`Arm`/`Disarm`/`OnTick`/`RearmRepeat`/`Revoke`、不变量与活性） |
| Create | `internal/actor/gen/timeout/timeout_actor.gen.go` | `timeout` | 由 `tools/specgen` 生成的零反射 `TimeoutActor` |
| Create | `internal/actor/gen/timeout/adapter.go` | `timeout` | 极薄 `TimeoutDomainAdapter`：经共享 `StateManager` 读写 `KeyTimeoutDomainState` 并桥接 `timeout/domain` |
| Create | `internal/actor/gen/timeout/timeout_actor_test.go` | `timeout_test` | Tier 1 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 闭环测试与 5 探针对抗矩阵 `TestTimeoutActor_Adversarial` |
| Create | `internal/actor/gen/timeout/timeout_formal_test.go` | `timeout_test` | `//go:build formal` 正向 `VerifyCached` 证明 + `NegativeControl` 变异阻断测试 |
| Create | `verification/tla/generated/Timeout.tla` | — | 由 `tools/specgen` 生成的 `Timeout` TLA+ 模型 |
| Create | `verification/tla/generated/Timeout.cfg` | — | 由 `tools/specgen` 生成的 `Timeout` TLC 配置 |
| Create/Modify | `verification/tla/generated/proofs.lock.json` | — | 由 `scripts/verify-tla.go --write` 写入/更新 `Timeout` 证明指纹 |

---

## 3. 保姆级实现细则

### 3.1 `contracts/actors/timeout_spec.go` 控制状态机与非空洞 TLA+ 性质

- 常量：`const TimeoutDueReminder = "timeout_due"`、`const DefaultRepeatReminderTTL = time.Second`（spec 级合法常量，满足 `006` `[SPEC001]`；`"timeout_due"` 作为外部调度唤醒标记，实际到期推进经 `OnTick(req TimeoutTickReq)` RPC 传入 `TickGen`/`LogicalNow`/`DownstreamID`/`OperationID`）。
- **控制结构体 `TimeoutControl`**（全部有限域，零无界计数）：
  - `Phase TimeoutPhase`（`//tla:default TimeoutIdle`，枚举：`TimeoutIdle = "IDLE"`、`TimeoutArmed = "ARMED"`、`TimeoutExpired = "EXPIRED"`、`TimeoutRevoked = "REVOKED"`）；
  - `TimerArmed bool`（是否已挂起业务提醒 `"timeout_due"`）；
  - `PendingReschedule bool`（周期模式下是否待续挂下一次 `"timeout_due"`）；
  - `LastTickFired bool`（最近一次动作是否触发了到期 `Emit`）。
- **五大动作（全部切分点位于顶层，100% 满足 `[SPEC006]`；切分点后的纯 `StmtReturn(ExprDomainResp)` 尾 Stage 遵循 `007`/`009` 方法级 `domResp` 提升与 TLA+ 省略契约；重复 `Arm`/`Disarm`/`Revoke` 由 `s.Require` 返回 `actorrt.ErrPreconditionFailed`，供 `023` 调用方区分幂等与非法转换）**：
  1. `//nerv:rpc` `Arm(req TimeoutArmReq) (TimeoutResp, error)`：
     - `s.Require(s.ctrl.Phase == TimeoutIdle)`；
     - `switch actorspec.EvalResp(s.dom.EvalArm(req))` 穷举 `OutcomeArmed`（置 `Phase = TimeoutArmed`、`TimerArmed = true`、`PendingReschedule = false`、`LastTickFired = false`）；
     - 顶层切分点：`s.ScheduleReminder(TimeoutDueReminder, req.After)` → 返回 `actorspec.DomainResp[TimeoutResp]()`。
  2. `//nerv:rpc` `Disarm(req TimeoutDisarmReq) (TimeoutResp, error)`：
     - `s.Require(s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired)`；
     - `switch actorspec.EvalResp(s.dom.EvalDisarm(req))` 穷举 `OutcomeDisarmed`（置 `Phase = TimeoutIdle`、`TimerArmed = false`、`PendingReschedule = false`、`LastTickFired = false`）；
     - 顶层切分点：`s.CancelReminder(TimeoutDueReminder)` → 返回 `actorspec.DomainResp[TimeoutResp]()`。
  3. `//nerv:rpc` `OnTick(req TimeoutTickReq) (TimeoutResp, error)`：
     - `switch actorspec.EvalResp(s.dom.EvalTick(req))` 穷举 3 分支：
       - `OutcomeExpiredOneShot`：首行 **`s.BranchRequire((s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired) && s.ctrl.TimerArmed)`**（确保 Go 与 TLA+ 中 `Idle`/`Revoked` 永不复活且单次模式永不双发！），置 `Phase = TimeoutExpired`、`TimerArmed = false`、`PendingReschedule = false`、`LastTickFired = true`，`s.Emit("timeout_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)`；
       - `OutcomeExpiredRepeat`：首行 **`s.BranchRequire((s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired) && s.ctrl.TimerArmed)`**，置 `Phase = TimeoutExpired`、`TimerArmed = true`、`PendingReschedule = true`、`LastTickFired = true`，`s.Emit("timeout_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)`；
       - `OutcomeGhostIgnored`：置 `LastTickFired = false`（滞后幽灵/已撤防/已撤权 Tick 零 `Emit`、零状态推进）；
     - 顶层切分点：`s.WakeSelf("RearmRepeat", "repeat")` → 返回 `actorspec.DomainResp[TimeoutResp]()`。
  4. `//nerv:trigger=wake` `RearmRepeat() error`：
     - `s.Require(s.ctrl.Phase == TimeoutExpired && s.ctrl.PendingReschedule)`；
     - `s.ctrl.PendingReschedule = false`、`s.ctrl.TimerArmed = true`；
     - 顶层切分点：`s.ScheduleReminder(TimeoutDueReminder, DefaultRepeatReminderTTL)`。
  5. `//nerv:rpc` `Revoke(req TimeoutRevokeReq) (TimeoutResp, error)`：
     - `s.Require(s.ctrl.Phase != TimeoutRevoked)`；
     - `switch actorspec.EvalResp(s.dom.EvalRevoke(req))` 穷举 `OutcomeRevoked`（置 `Phase = TimeoutRevoked`、`TimerArmed = false`、`PendingReschedule = false`、`LastTickFired = false`）；
     - 顶层切分点：`s.CancelReminder(TimeoutDueReminder)` → 返回 `actorspec.DomainResp[TimeoutResp]()`。
- **必验非空洞单状态 TLA+ 性质**（状态空间目标 `<= 30,000` states）：
  - `//tla:invariant` `Inv_NoGhostExpireWhenIdleOrRevoked`：`actorspec.Implies(s.ctrl.Phase == TimeoutIdle || s.ctrl.Phase == TimeoutRevoked, !s.ctrl.LastTickFired && !s.ctrl.TimerArmed && !s.ctrl.PendingReschedule)`；
  - `//tla:liveness` `Live_OutboxDrains`：`actorspec.OutboxEmpty()`；
  - 自动内置 `TypeOK` 与 `OutboxAckReminderInvariant`。

### 3.2 `internal/actor/gen/timeout/adapter.go`

- 定义 `const KeyTimeoutDomainState = "nerv:timeout:domain"`；
- `TimeoutDomainAdapter` 仅持有只读 `State actorrt.StateManager`（零内存可变字段、无未用字段），`TimeoutActorConfig` 设 **`SkipUnchangedSave: false`**；
- `EvalArm`/`EvalDisarm` 委托 `domain.OnCondition`，`EvalTick` 委托 `domain.OnTick`，`EvalRevoke` 委托 `domain.OnRevoke`；回合内暂存读写统一使用 `context.Background()` 调用 `State.Get`/`State.Set(context.Background(), KeyTimeoutDomainState, next)`（绝不调用 `State.Save`），随 `SaveAtomic` 同事务原子提交/回滚。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actor/gen/timeout/timeout_actor_test.go`（含 `TestTimeoutActor_Adversarial`）**：
   - **震荡零幽灵报警（Probe 1 & 2）**：`Arm(gen=1)` → `Disarm`（断言 `CancelReminder`）→ 重新 `Arm(gen=3)` → 投递旧 `OnTick(tickGen=1)` 断言 `LastTickFired == false`、Outbox 长度为 `0`；投递新 `OnTick(tickGen=3)` 断言同回合落盘并经 `InMemoryBus` 完成 `AckOutbox`；
   - **周期续报与撤权终止（Probe 1 & 3）**：配置 `RepeatEvery = 12h`，首次 `OnTick` 触发 `Emit` 并经 `WakeSelf("RearmRepeat")` 续挂 `"timeout_due"`；随后 `Revoke` 取消提醒且后续滞后 `OnTick` 与 `Arm` 均零触发；
   - **双键回滚与 SQLite 冷重启（Probe 3 & 4）**：`FailNextSave` 同时回滚 `TimeoutControl` 与 `domain.TimeoutState`；SQLite `Close` + 重开后 `Generation`/`ArmedAt`/`NextFireAt` 与未消账 Outbox 100% 恢复。
2. **`internal/actor/gen/timeout/timeout_formal_test.go`（`//go:build formal`）**：
   - 正向 `TestTimeoutActor_Formal_TLC`：调用 `tlcrunner.VerifyCached` 验证命中 `proofs.lock.json` 0s 跳过（通过 `tools/formallock`）；
   - 负控 `TestTimeoutActor_NegativeControl_GhostExpireOnRevoked`：变异 `Timeout.tla` 使 `Revoke` 后仍允许置 `LastTickFired = TRUE`，断言真实 TLC 捕获 `Inv_NoGhostExpireWhenIdleOrRevoked` 违例。
3. **全局质检收口**：执行 `go run ./scripts/verify-tla.go --write` 与 `go run ./scripts/check-go-quality.go --full`，确认全部通过且热态二次运行 `Gate`+`Timeout` 证明均 **0s 跳过**、总耗时 `< 30s`。
