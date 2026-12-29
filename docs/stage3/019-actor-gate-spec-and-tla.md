# 分片 019：`GateActor` Model-First 规约、双端代码生成与 TLC 形式化证明

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.3 & §6.1、[../stage1/006-specgen-ir-parser-and-validator.md](../stage1/006-specgen-ir-parser-and-validator.md)–[009](../stage1/009-specgen-tla-codegen-and-formal-tests.md) 以及 [../stage2/016-domain-gate-lattice-and-kleene.md](../stage2/016-domain-gate-lattice-and-kleene.md)。
> **前置依赖**：Stage 1（`003`–`009` `actorrt`/`relay`/`specgen`/`tlcrunner`）、Stage 2（`016` `internal/actor/gate/domain`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 Stage 2 的纯领域半格内核 `internal/actor/gate/domain` 封装为第一个 **Model-First 受控 Actor（`GateActor`）**，通过 `tools/specgen` 同源生成生产 Go 代码与 TLA+ 模型，并经真实 `tlc2.TLC` 锁定到 `verification/tla/generated/proofs.lock.json`：

1. **`contracts/actors/gate_spec.go`**：声明 `//nerv:actor Gate` 控制协议，涵盖 `ApplyEvent`（调用 `gate/domain` 归约半格并产出边沿/冲突决策，若发生 `rising` 边沿则在**同一 Actor 回合原子写盘并入队 Outbox**，触发 `Emit` 通知下游 `ReflexActor`/`TimeoutActor`）、`TryGC`（仅当 `Phase == GateResolved` 且 `OutboxEmpty()` 时允许回收，未结案永久零驱逐），以及可被真实 TLC 杀死的非空洞单状态 `//tla:invariant` 与 `//tla:liveness`。
2. **薄适配器 + 同源双生成产物**：实现 `internal/actor/gen/gate/adapter.go`（零内存可变状态，通过共享 `actorrt.StateManager` 暂存 `KeyGateDomainState = "nerv:gate:domain"`，由 `a.rt.SaveAtomic` 与 `KeyActorEnvelope` 在同一 `State.Save` 事务中原子提交、失败由 `State.Flush` 一并回滚！），运行 `tools/specgen/cmd/specgen` 生成 `gate_actor.gen.go` 与 `verification/tla/generated/Gate.{tla,cfg}`，并经 `scripts/verify-tla.go --write` 写入 `verification/tla/generated/proofs.lock.json`。
3. **行为闭环与正/负控形式化验证**：在 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 上验证乱序收敛、冲突阻断、同事务原子提交/回滚、冷重启恢复与 GC 豁免；在 `//go:build formal` 下验证 `VerifyCached` 0s 缓存命中与负控变异阻断。

- **绝对禁止事项**：
  - **严禁**手改生成文件 `gate_actor.gen.go` 或 `Gate.{tla,cfg}`（必须由 `specgen` 生成并通过 `scripts/verify-tla.go` 漂移检测）；
  - **严禁**把业务半格计算逻辑写进 `contracts/actors/gate_spec.go` 或在 `adapter.go` 中调用 `State.Save`（必须由 `gate_actor.gen.go` 的 `SaveAtomic` 统一原子提交）；
  - **严禁**在 `gate_formal_test.go` 的正向测试中绕过 `tlcrunner.VerifyCached`（必须通过 `tools/formallock` 静态检查）。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `contracts/actors/gate_spec.go` | `actors` | `//nerv:actor Gate` 规约（`GateControl`、`ApplyEvent`/`TryGC`、`Inv_ConflictBlocksEmit`、`Inv_ActiveNeverGCed`、`Live_OutboxDrains`） |
| Create | `internal/actor/gen/gate/gate_actor.gen.go` | `gate` | 由 `tools/specgen` 生成的零反射 `GateActor`（经 `// Code generated` 标记） |
| Create | `internal/actor/gen/gate/adapter.go` | `gate` | 极薄 `GateDomainAdapter`：经共享 `StateManager` 读写 `KeyGateDomainState` 并桥接 `gate/domain.ApplyObservations`/`CanGC` |
| Create | `internal/actor/gen/gate/gate_actor_test.go` | `gate_test` | Tier 1 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 闭环测试与 5 探针对抗矩阵 `TestGateActor_Adversarial` |
| Create | `internal/actor/gen/gate/gate_formal_test.go` | `gate_test` | `//go:build formal` 正向 `VerifyCached` 证明 + `NegativeControl` 变异阻断测试 |
| Create | `verification/tla/generated/Gate.tla` | — | 由 `tools/specgen` 生成的 `Gate` TLA+ 模型 |
| Create | `verification/tla/generated/Gate.cfg` | — | 由 `tools/specgen` 生成的 `Gate` TLC 配置 |
| Create/Modify | `verification/tla/generated/proofs.lock.json` | — | 由 `scripts/verify-tla.go --write` 写入/更新 `Gate` 证明指纹 |

---

## 3. 保姆级实现细则

### 3.1 `contracts/actors/gate_spec.go` 控制状态机与非空洞 TLA+ 性质

- **控制结构体 `GateControl`**（零无界计数溢出风险，全部字段满足 `[SPEC002]` 有限域）：
  - `Phase GatePhase`（`//tla:default GateActive`，枚举：`GateActive = "ACTIVE"`、`GateConflict = "CONFLICT"`、`GateResolved = "RESOLVED"`、`GateGCed = "GCED"`）；
  - `LastActionEmitted bool`（记录最近一次动作是否触发了 `Emit`）；
  - `EverResolved bool`（记录当前实例是否处于已结案可达 GC 状态）。
- **核心 RPC 动作**：
  1. `//nerv:rpc` `ApplyEvent(req GateApplyReq) (GateApplyResp, error)`：
     - `s.Require(s.ctrl.Phase != GateGCed)`（已回收墓碑拒绝死灰复燃，防迟到旧消息重建实例）；
     - `switch actorspec.EvalResp(s.dom.EvalApply(req))` 穷举 4 种 `GateEvalOutcome` 枚举分支（满足 `[SPEC003]`）：
       - `OutcomeRisingReady`：`s.ctrl.Phase = GateActive`、`s.ctrl.LastActionEmitted = true`、`s.ctrl.EverResolved = false`，调用 `s.Emit("gate_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)`（与状态更新同回合原子落盘！），`return actorspec.DomainResp[GateApplyResp](), nil`；
       - `OutcomeConflict`：`s.ctrl.Phase = GateConflict`、`s.ctrl.LastActionEmitted = false`、`s.ctrl.EverResolved = false`（**严禁调用 `s.Emit`**，强制阻断放行！），`return actorspec.DomainResp[GateApplyResp](), nil`；
       - `OutcomeResolved`：`s.ctrl.Phase = GateResolved`、`s.ctrl.LastActionEmitted = false`、`s.ctrl.EverResolved = true`，`return actorspec.DomainResp[GateApplyResp](), nil`；
       - `OutcomeNoChange`：`s.ctrl.Phase = GateActive`、`s.ctrl.LastActionEmitted = false`、`s.ctrl.EverResolved = false`，`return actorspec.DomainResp[GateApplyResp](), nil`。
  2. `//nerv:rpc` `TryGC(req GateGCReq) (GateGCResp, error)`：
     - `s.Require(s.ctrl.Phase == GateResolved)`（未结案的 `GateActive` 与 `GateConflict` **数学上永久免疫驱逐**！）；
     - `s.Require(actorspec.OutboxEmpty())`（有未消账 Outbox 时严禁回收状态！）；
     - `switch actorspec.EvalResp(s.dom.EvalGC(req))` 穷举：
       - `OutcomeGCAllow`：`s.ctrl.Phase = GateGCed`、`s.ctrl.LastActionEmitted = false`（保持 `EverResolved == true`），`return actorspec.DomainResp[GateGCResp](), nil`；
       - `OutcomeGCDefer`：`return actorspec.DomainResp[GateGCResp](), nil`（满足 `[SPEC003]` 非空收口）。
- **必验非空洞单状态 TLA+ 性质**（全部由 `specgen` 自动转入 `Gate.cfg` 并经真实 TLC 检验，状态空间目标 `<= 20,000` states）：
  - `//tla:invariant` `Inv_ConflictBlocksEmit`：`actorspec.Implies(s.ctrl.Phase == GateConflict, !s.ctrl.LastActionEmitted)`；
  - `//tla:invariant` `Inv_ActiveNeverGCed`：`actorspec.Implies(s.ctrl.Phase == GateGCed, s.ctrl.EverResolved && actorspec.OutboxEmpty())`（若变异移除 `TryGC` 的 `Phase == GateResolved` 护卫，TLC 立刻到达 `Phase == "GCED" /\ ~EverResolved` 报错！）；
  - `//tla:liveness` `Live_OutboxDrains`：`actorspec.OutboxEmpty()`（经 `specgen` 包装为 `[]<>(Len(outbox) = 0)`）；
  - 自动内置 `TypeOK` 与 `OutboxAckReminderInvariant`。

### 3.2 `internal/actor/gen/gate/adapter.go`（零内存可变态 + 同事务原子落盘）

- 定义 `const KeyGateDomainState = "nerv:gate:domain"`；
- `GateDomainAdapter` 持有只读依赖：`State actorrt.StateManager` 与 `Derived domain.DerivedFunc`（零内存可变字段）；
- `GateActorConfig` 必须设置 **`SkipUnchangedSave: false`**（确保 `OutcomeNoChange` 更新 `KeyGateDomainState` 时，`a.rt.SaveAtomic` 恒执行 `State.Save(ctx)` 将 `KeyActorEnvelope` 与 `KeyGateDomainState` 在**同一单事务中原子提交**；失败时 `SaveAtomic` 的 `State.Flush` 同时回滚两者！）；
- `EvalApply(req)`：从 `State.Get(ctx, KeyGateDomainState, &cur)` 加载当前 `domain.GateState`（`actorrt.ErrStateNotFound` 视为零值）→ 调用 `domain.ApplyObservations` → 调用 `State.Set(ctx, KeyGateDomainState, next)`（**绝不调用 `State.Save`**）→ 按优先级映射枚举：`next.Conflict` → `OutcomeConflict`；`len(res.Rising) > 0` → `OutcomeRisingReady`；`next.ResolvedAt != nil` → `OutcomeResolved`；其余 → `OutcomeNoChange`；
- `EvalGC(req)`：加载 `KeyGateDomainState` → 调用 `domain.CanGC(cur, req.LogicalNow, req.IdleFor)`，为 `true` 时调用 `State.Remove(ctx, KeyGateDomainState)`（随 `SaveAtomic` 原子删除）并返回 `OutcomeGCAllow`，否则返回 `OutcomeGCDefer`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actor/gen/gate/gate_actor_test.go`（含 `TestGateActor_Adversarial`）**：
   - **同回合原子 Outbox + `InMemoryBus` 端到端闭环（Probe 1 & 3）**：喂入乱序事件触发 `rising`，验证 `GateActor` 在单次 `SaveAtomic` 中同时提交 `KeyActorEnvelope`、`KeyGateDomainState` 与 Outbox，经 `InMemoryBus` + `NewTurnLockedInvoker` 投递至假下游并完成 `AckOutbox`；
   - **双键原子回滚（Probe 4）**：注入 `FailNextSave` 验证 `GateControl` 与 `domain.GateState`（`Slots`/`Pins`）**同时回滚**，零脏态、零误发 Outbox；
   - **冲突阻断与 GC 永久豁免（Probe 2 & 3）**：触发同版本异参冲突后断言 `Phase == GateConflict`、Outbox 长度为 `0`、`TryGC` 返回 `actorrt.ErrPreconditionFailed`；结案但仍有未消账 Outbox 时 `TryGC` 返回 `ErrPreconditionFailed`；结案且队空、满 `idle_for` 后 `TryGC` 成功转入 `GateGCed` 并清理 `KeyGateDomainState`，此后迟到事件返回 `ErrPreconditionFailed`；
   - **SQLite 冷重启持久性（Probe 3）**：用 Stage 1 `005` `SQLiteStateManager` 跑完整 `ApplyEvent` → `Close` → 重新 `OpenSQLiteStore` 冷重启，断言 `GateControl`、`domain.GateState`（`Slots`/`Pins`/`ResolvedAt`）与未消账 Outbox 100% 恢复。
2. **`internal/actor/gen/gate/gate_formal_test.go`（`//go:build formal`）**：
   - 正向 `TestGateActor_Formal_TLC`：调用 `tlcrunner.VerifyCached` 验证 `Gate.tla`/`Gate.cfg` 命中 `proofs.lock.json` 0s 跳过（通过 `tools/formallock`）；
   - 负控 `TestGateActor_NegativeControl_GCWhileActive`：变异 `Gate.tla` 移除 `TryGC` 的 `Phase == GateResolved` 护卫，断言真实 TLC 捕获 `Inv_ActiveNeverGCed` 违例。
3. **全局质检收口**：执行 `go run ./scripts/verify-tla.go --write`（首次写入 `proofs.lock.json`），再执行 `go run ./scripts/check-go-quality.go --full`，确认全部通过且热态二次运行 `Gate` 证明 **0s 跳过**、总耗时 `< 30s`。
