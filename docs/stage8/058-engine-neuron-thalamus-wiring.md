# 分片 058：`replay` 与 `Engine` 接入 `NeuronActor`、丘脑路由与盲区蓄水池

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §5.4 & §6.2、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md) 以及 [053](./053-domain-neuron-leaky-integrator.md)–[056](./056-thalamus-virtual-sensor-and-hybrid-router.md)。
> **前置依赖**：Stage 7（`051` `cutover.go`）、Stage 8（`053`–`056`）。
> **工作量预算**：`C=3, B=3, L=1 (≈600 LOC 增量接入), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片完成 **`replay` 表达式求值层与 `internal/runtime/engine` 编排引擎** 对 `NeuronActor`、`thalamus.HybridRouter` 与 `blindspot.Reservoir` 的无缝接线（100% 数据库无关、零 `nib`、零 `internal/authz` 导入、零 TLA+ 变更，且与 `059` REST/WebUI/CLI 彻底解耦以严守 `SWU <= 12`）：

1. **`internal/replay/eval.go` 增量编译 `plan.Neurons`**：
   - 在 `NewExprEvaluator` 中编译每个 `lang.PlanNeuronNode` 的 `Inputs`（`KeyExpr`/`ScoreExpr`/`WhenExpr`/`EvidenceKeyExpr`）与 `Emits[].Attrs`，导出 `EvalNeuronInput` 与 `EvalNeuronEmitAttrs`。
2. **`NeuronActor` 编排、冷重启安全的 `TopEvidence` 回水与全生命周期联动（`engine.go`/`lifecycle.go`/`cutover.go`/`neuron_wire.go`）**：
   - `IngestEvent` 命中 `PlanNeuronNode` 时调用 `NeuronActor.IngestEvidence`；在 `routingPublisher.PublishOutbox` 延迟队列与 `recoverOutboxes`/`recoverActorOutbox` 中完整纳入 `"neuron"` 类型，并将 `BoundaryNeuronToReflex` 路由至匹配 `neuron.<name>.fired["<emit>"]` 的下游 `ReflexActor`；
   - **冷重启安全的 `TopEvidence` 血缘回水**：因 `054` `NeuronActor` Outbox 仅携带 `operation_id` 等紧凑控制字段，Outbox 派发阶段从 `neuron.KeyNeuronDomainState` 调用 `053` `domain.TopKEvidence` / `ComputePotential` 实时回水 `TopEvidence` 与 `Potential` 注入下游 `Reflex` 载荷（冷重启后照常完整传递给 `r42_new_research`！）；
   - 在 `UnloadUnit`（`engine.go`）、`ResolveUnit`（`lifecycle.go`）与 `CutoverUnit`（`cutover.go`）统一调用 `neuron_wire.go` 提供的 `revokeUnitNeurons` 与 `syncRouterUnitStatus`/`registerRouterUnit`，并暴露只读实时电位查询 `ListNeuronSnapshots(ctx, unitID)`。
3. **无递归死循环的丘脑被动唤醒与盲区采样（`neuron_wire.go`）**：
   - 通过 `056` `Router.RouteAndSample(ctx, ev, e.cfg.Blindspot)` 一次完成活跃/休眠路由与 `"global"` 盲区采样；
   - 对命中的 `WakeDormantUnitIDs`，通过 `e.bg.admit()` / `defer e.bg.done()` 与有界脱钩上下文 `context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)` 异步调用 `WakeUnit(ctx, id, "passive_wake")`——**仅当 `WakeUnit` 返回 `nil` 时经非递归直投路径 `ingestDirect` 重投 `ev`（绝不再进被动唤醒分支，彻底杜绝无限唤醒死循环！）**。

- **绝对禁止事项**：
  - **严禁**在 `internal/runtime/engine/` 非测试源码中导入 `internal/authz`、`internal/server`、SQLite 或 `nib`；
  - **严禁**修改 `contracts/actors/`（保持四大 TLA+ 0s 跳过）；
  - **严禁**在持锁期间调用任何 `ctx`/Store/Collector 方法（100% 通过 `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/replay/eval.go` | `replay` | 增量编译 `plan.Neurons` 并导出 `EvalNeuronInput` / `EvalNeuronEmitAttrs` |
| Modify | `internal/runtime/engine/engine.go` | `engine` | `EngineConfig` 增量 `Router`/`Blindspot`；`PublishOutbox`/`recoverOutboxes`/`eventMatchesOn`/`UnloadUnit` 纳入 `"neuron"` |
| Modify | `internal/runtime/engine/lifecycle.go` | `engine` | `SleepUnit`/`WakeUnit`/`ResolveUnit` 联动 `syncRouterUnitStatus` 与 `revokeUnitNeurons` |
| Modify | `internal/runtime/engine/cutover.go` | `engine` | `CutoverUnit` 联动 `revokeUnitNeurons` 与 `registerRouterUnit` 重注册新版路由 |
| Create | `internal/runtime/engine/neuron_wire.go` | `engine` | `NeuronSnapshot`、`dispatchNeurons`、`ListNeuronSnapshots`、Outbox 血缘回水、无递归被动唤醒与 `revokeUnitNeurons` |
| Create | `internal/runtime/engine/neuron_wire_test.go` | `engine_test` | `NeuronActor` 闭环、`TopEvidence` 冷重启回水、无递归被动唤醒、盲区采样与 5 探针对抗矩阵 `TestEngineNeuronThalamus_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/replay/eval.go` 与 `engine.go` 扩展

- `replay.ExprEvaluator`：新增 `compiledNeuron` 编译 `plan.Neurons` 的 `Inputs` 与 `Emits`，暴露 `EvalNeuronInput(neuronAddr, inputName, evalCtx) (key string, weight float64, evidenceKey string, matched bool, err error)` 与 `EvalNeuronEmitAttrs(neuronAddr, emitName, evalCtx) (map[string]any, error)`；
- `engine.go`：`eventMatchesOn` 增量支持 `ev.SignalType == "neuron"` 匹配 `neuron.<name>.fired["<emit>"]`；`PublishOutbox` 与 `recoverOutboxes`/`recoverActorOutbox` 新增 `"neuron"` 分支，与 `"gate"`/`"timeout"`/`"reflex"` 保持同构静止栅栏排空。

### 3.2 `internal/runtime/engine/neuron_wire.go`

- `NeuronSnapshot`：`UnitID`、`NeuronAddr`、`ResourceKey`、`Potential`、`Threshold`、`InCooldown`、`SuppressedCount`、`Revoked`、`TopEvidence []neurondomain.EvidenceLineage`、`UpdatedAt`；
- Outbox `DownstreamID` 约定：`encodeActorID(unitID, neuronAddr, resourceKey)`；投递 `BoundaryNeuronToReflex` 时解码 `(unitID, neuronAddr, resourceKey)`，加载 `neuron.KeyNeuronDomainState` 实时计算 `ComputePotential` 与 `TopKEvidence` 注入下游 `Reflex` 载荷（耐杀进程冷重启！）；
- 被动唤醒防死循环：`IngestEvent` 经 `Router.RouteAndSample(ctx, ev, e.cfg.Blindspot)` 路由；若 `len(res.WakeDormantUnitIDs) > 0`，对每个 `id` 在 `e.bg.admit()` 托管协程内用 `context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)` 调用 `WakeUnit`，仅 `err == nil` 时调用内部 `ingestDirect(wakeCtx, id, ev)`（跳过被动唤醒与盲区采样），`WakeUnit` 报错时仅记错误绝不重试死循环；
- `ListNeuronSnapshots(ctx, unitID)`：扫描 `Store.ListActors(ctx, "neuron")` 过滤 `unitID`，调用 `ComputePotential` + `TopKEvidence` 返回有序非 `nil` 切片。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/engine/neuron_wire_test.go`（含 `TestEngineNeuronThalamus_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（`NeuronActor` 阈值激发 + `cooldown` 节流 `r42` 但不静音旁路 `erya`）**：
   - 构造含 `neuron`（`threshold = 1.0`, `cooldown = 1h`）+ 旁路 `reflex`（`erya`）+ 下游 `reflex`（`r42` 监听 `neuron.<name>.fired["launch_study"]`）的规则；连续投递正/负快讯验证旁路 `erya` 100% 全量执行、下游 `r42` 仅执行 `1` 次且 `ListNeuronSnapshots` 返回准确实时电位与正负血缘；
2. **Probe 2（`BoundaryNeuronToReflex` SQLite 冷重启 `TopEvidence` 完整回水）**：
   - 触发 `NeuronActor` 写盘 Outbox 后在投递前停机冷重启 `Engine #2` → `Recover()` 补推 Outbox 断言下游 `Reflex` 收到完整 `TopEvidence` 血缘且零重复执行；
3. **Probe 3（`Dormant` 被动唤醒、防无限唤醒死循环与盲区采样）**：
   - `SleepUnit` 后投递命中唤醒锚点的事件 → 验证异步唤醒至 `ACTIVE` 且重投事件生效；
   - 模拟 `WakeUnit` 失败（如采集器报错或单元并发 `RESOLVED`）→ 断言零递归死循环、`< 500ms` 干净收束；投递未命中野生信号 → 断言写入 `"global"` 盲区蓄水池；
4. **Probe 4（`ResolveUnit` 与 `CutoverUnit` 联动撤权 `NeuronActor` 与路由同步）**：
   - `ResolveUnit` 后断言 `NeuronActor` 已撤权且从 `HybridRouter` 彻底摘除；`CutoverUnit` 后断言旧 `NeuronActor` 撤权且 `HybridRouter` 注册新版规则；
5. **Probe 5（零 `authz`/SQLite/`nib` 红线与全局门禁收口）**：
   - 断言 `internal/runtime/engine` 非测试源码零导入 `internal/authz`/`internal/server`/`modernc.org/sqlite`/`nib`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
