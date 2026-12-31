# 分片 054：`NeuronActor` Model-First 规约、双端代码生成与 TLC 形式化证明

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §6.1、[../stage1/006-specgen-ir-parser-and-validator.md](../stage1/006-specgen-ir-parser-and-validator.md)–[009](../stage1/009-specgen-tla-codegen-and-formal-tests.md)、[../stage3/019-actor-gate-spec-and-tla.md](../stage3/019-actor-gate-spec-and-tla.md) 以及 [053-domain-neuron-leaky-integrator.md](./053-domain-neuron-leaky-integrator.md)。
> **前置依赖**：Stage 1（`003`–`009` `actorrt`/`relay`/`specgen`/`tlcrunner`）、Stage 8（`053` `internal/actor/neuron/domain`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 `053` 纯领域漏水积分内核 `internal/actor/neuron/domain` 封装为第四大 **Model-First 受控 Actor（`NeuronActor`）**，通过 `tools/specgen` 同源生成生产 Go 代码与 TLA+ 模型，并经真实 `tlc2.TLC` 锁定到 `verification/tla/generated/proofs.lock.json`：

1. **`contracts/actors/neuron_spec.go`**：声明 `//nerv:actor Neuron` 控制协议，覆盖 `IngestEvidence`（调用 `neuron/domain.ApplyEvidence` 归约双通道半格与最小时间锚点，达阈值且未撤权/未冷却时在**同一 Actor 回合原子写盘并入队 Outbox** 派发 `neuron_to_reflex`；处于 `cooldown` 或已撤权时绝不发射 `Emit` 但 100% 吸收证据）与 `Revoke`（撤权阻止一切后续发射），以及可被真实 TLC 捕获的非空洞单状态 `//tla:invariant` 与 `//tla:liveness`。
2. **薄适配器 + 同源双生成产物**：实现 `internal/actor/gen/neuron/adapter.go`（零内存可变状态，经共享 `actorrt.StateManager` 读写 `KeyNeuronDomainState = "nerv:neuron:domain"`，由 `neuron_actor.gen.go` 的 `SaveAtomic` 与 `KeyActorEnvelope` 同事务原子提交、失败由 `State.Flush` 同时回滚！），运行 `tools/specgen` 生成 `neuron_actor.gen.go` 与 `verification/tla/generated/Neuron.{tla,cfg}`，并经 `go run ./scripts/verify-tla.go --write` 写入 `proofs.lock.json`（`verify-tla.go` 自动发现 `contracts/actors/*_spec.go`，零改动脚本！）。
3. **行为闭环与正/负控形式化验证**：在 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 上验证乱序收敛、`cooldown` 节流不丢证据、同事务原子回滚与冷重启恢复；在 `//go:build formal` 下验证 `VerifyCached` 0s 缓存命中与负控变异阻断。

- **绝对禁止事项**：
  - **严禁**手改生成文件 `neuron_actor.gen.go` 或 `Neuron.{tla,cfg}`（必须由 `specgen` 生成并通过 `scripts/verify-tla.go` 漂移检测）；
  - **严禁**在 `adapter.go` 中调用 `State.Save`（必须由 `neuron_actor.gen.go` 的 `SaveAtomic` 统一原子提交）；
  - **严禁**在 `neuron_formal_test.go` 的正向测试中绕过 `tlcrunner.VerifyCached`（必须通过 `tools/formallock` 静态检查）。

---

## 2. 精确文件清单（共 10 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/protocol/envelope.go` | `protocol` | 注册 `BoundaryNeuronToReflex HandoffBoundary = "neuron_to_reflex"` 及 `isValidHandoffBoundary` 放行 |
| Modify | `internal/protocol/protocol_test.go` | `protocol_test` | 扩展 `TestOutboxBoundaryWireValues` 覆盖 `BoundaryNeuronToReflex` |
| Create | `contracts/actors/neuron_spec.go` | `actors` | `//nerv:actor Neuron` + `//nerv:actor_type neuron` 规约（`NeuronControl`、`IngestEvidence`/`Revoke`、DTO、`Inv_RevokedNeverFiresEmit`、`Live_OutboxDrains`） |
| Create | `internal/actor/gen/neuron/neuron_actor.gen.go` | `neuron` | 由 `tools/specgen` 生成的零反射 `NeuronActor`（`// Code generated`） |
| Create | `internal/actor/gen/neuron/adapter.go` | `neuron` | 极薄 `NeuronDomainAdapter`（含同包类型别名、火前 `admitFire()` + 路由前置校验与 `KeyNeuronDomainState` 读写） |
| Create | `internal/actor/gen/neuron/neuron_actor_test.go` | `neuron_test` | Tier 1 `MemHarness` + `InMemoryBus` + `SQLiteStateManager` 闭环测试与 5 探针对抗矩阵 `TestNeuronActor_Adversarial` |
| Create | `internal/actor/gen/neuron/neuron_formal_test.go` | `neuron_test` | `//go:build formal` 正向 `VerifyCached` 证明 + `NegativeControl` 变异阻断测试 |
| Create | `verification/tla/generated/Neuron.tla` | — | 由 `tools/specgen` 生成的 `Neuron` TLA+ 模型 |
| Create | `verification/tla/generated/Neuron.cfg` | — | 由 `tools/specgen` 生成的 `Neuron` TLC 配置 |
| Modify | `verification/tla/generated/proofs.lock.json` | — | 由 `scripts/verify-tla.go --write` 更新锁定 `Neuron` 证明指纹 |

---

## 3. 保姆级实现细则

### 3.1 `contracts/actors/neuron_spec.go` 控制状态机与非空洞 TLA+ 性质

- **规约头注释**：严格声明 `//nerv:actor Neuron` 与 **`//nerv:actor_type neuron`**（确保 `SourceActorType` 与生成 `operationID` 前缀为小写 `"neuron"`，对齐 `gate_spec.go`/`timeout_spec.go`/`reflex_spec.go`！）；
- **冻结 DTO 与领域接口**：
  - `NeuronIngestReq { Input domain.EvidenceInput; LogicalNow time.Time; DownstreamID string; OperationID string }`、`NeuronIngestResp = domain.NeuronDecision`；
  - `NeuronRevokeReq { NewAuthzEpoch uint64; LogicalNow time.Time }`、`NeuronRevokeResp { Revoked bool; AuthzEpoch uint64 }`；
  - `NeuronEvalOutcome`（4 值：`OutcomeNeuronFire`、`OutcomeNeuronSuppressedCooldown`、`OutcomeNeuronRevoked`、`OutcomeNeuronNoFire`）、`NeuronRevokeOutcome`（2 值：`OutcomeNeuronRevokeApplied`、`OutcomeNeuronRevokeNoOp`，避免 `gocritic: singleCaseSwitch` 并自然建模幂等重复撤权！）；
  - `NeuronDomain` 嵌入 `actorspec.Domain`，声明 `EvalIngest(NeuronIngestReq) (NeuronEvalOutcome, NeuronIngestResp, error)` 与 `EvalRevoke(NeuronRevokeReq) (NeuronRevokeOutcome, NeuronRevokeResp, error)`；
- **控制结构体 `NeuronControl`**（满足 `[SPEC002]` 有限域，含防无限突发套索的 `PendingBurst` 有界计数器，状态空间 `<= 10,000` states）：
  - `Revoked bool`（`//tla:default false`）
  - `InCooldown bool`（`//tla:default false`）
  - `LastActionFired bool`（`//tla:default false`）
  - `EvidenceRecorded bool`（`//tla:default false`）
  - `PendingBurst uint8`（`//tla:bound 2`、`//tla:default 0`——对齐 `GateControl.PendingBurst`，防止 `Fire -> Deliver -> Fire` 无限套索破坏 `Live_OutboxDrains`！）
- **核心 RPC 动作**（`switch` 尾部均附标准 `return actorspec.DomainResp[...](), nil` 确保 `go/types` 编译通过）：
  1. `//nerv:rpc` `IngestEvidence(req NeuronIngestReq) (NeuronIngestResp, error)`：
     - `switch actorspec.EvalResp(s.dom.EvalIngest(req))` 穷举 4 种 `NeuronEvalOutcome`（满足 `[SPEC003]`）：
       - `OutcomeNeuronFire`：使用 **`s.BranchRequire(!s.ctrl.Revoked && (actorspec.OutboxEmpty() || s.ctrl.PendingBurst < 2))`**（严守 `[SPEC006]`，分支内仅允许 `BranchRequire`！）；更新 `PendingBurst`（若 `OutboxEmpty()` 置 `1` 否则 `PendingBurst + 1`）、`s.ctrl.InCooldown = true`、`s.ctrl.LastActionFired = true`、`s.ctrl.EvidenceRecorded = true`，调用 `s.Emit("neuron_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)`（同回合原子落盘！），`return actorspec.DomainResp[NeuronIngestResp](), nil`；
       - `OutcomeNeuronSuppressedCooldown`：若 `OutboxEmpty()` 复位 `PendingBurst = 0`，`s.ctrl.InCooldown = true`、`s.ctrl.LastActionFired = false`、`s.ctrl.EvidenceRecorded = true`（**严禁调用 `s.Emit`**，且证据已吸收！），`return actorspec.DomainResp[NeuronIngestResp](), nil`；
       - `OutcomeNeuronRevoked`：若 `OutboxEmpty()` 复位 `PendingBurst = 0`，`s.ctrl.Revoked = true`、`s.ctrl.LastActionFired = false`、`s.ctrl.EvidenceRecorded = true`（**严禁调用 `s.Emit`**，且证据已吸收！），`return actorspec.DomainResp[NeuronIngestResp](), nil`；
       - `OutcomeNeuronNoFire`：若 `OutboxEmpty()` 复位 `PendingBurst = 0`，`s.ctrl.InCooldown = false`、`s.ctrl.LastActionFired = false`、`s.ctrl.EvidenceRecorded = true`，`return actorspec.DomainResp[NeuronIngestResp](), nil`。
  2. `//nerv:rpc` `Revoke(req NeuronRevokeReq) (NeuronRevokeResp, error)`：
     - `switch actorspec.EvalResp(s.dom.EvalRevoke(req))` 穷举 2 分支：
       - `OutcomeNeuronRevokeApplied`：若 `OutboxEmpty()` 复位 `PendingBurst = 0`，`s.ctrl.Revoked = true`、`s.ctrl.LastActionFired = false`，`return actorspec.DomainResp[NeuronRevokeResp](), nil`；
       - `OutcomeNeuronRevokeNoOp`：若 `OutboxEmpty()` 复位 `PendingBurst = 0`，`return actorspec.DomainResp[NeuronRevokeResp](), nil`。
- **必验非空洞单状态 TLA+ 性质**：
  - `//tla:invariant` `Inv_RevokedNeverFiresEmit`：`actorspec.Implies(s.ctrl.Revoked, !s.ctrl.LastActionFired)`（若变异仅移除 `OutcomeNeuronFire` 中 `~Revoked` 合取项，保留 `(Len(outbox) = 0 \/ PendingBurst < 2)`，TLC 立刻捕获 `Revoked /\ LastActionFired` 违例！）；
  - `//tla:liveness` `Live_OutboxDrains`：`actorspec.OutboxEmpty()`；
  - 自动内置 `TypeOK` 与 `OutboxAckReminderInvariant`。

### 3.2 `internal/actor/gen/neuron/adapter.go`（零内存可变态 + 发射前置防污染 + 同事务原子落盘）

- 声明指向 `contracts/actors` 的同包类型与常量别名（对齐 `internal/actor/gen/gate/adapter.go`）；定义 `const KeyNeuronDomainState = "nerv:neuron:domain"`；
- `NeuronDomainAdapter` 持有只读依赖：`State actorrt.StateManager` 与 `Config domain.NeuronConfig`（零内存可变字段）；
- `NeuronActorConfig` 必须设置 **`SkipUnchangedSave: false`**（确保所有更新 `KeyNeuronDomainState` 的分支经 `SaveAtomic` 与 `KeyActorEnvelope` 在同一事务中原子提交，失败由 `State.Flush` 同时回滚！）；
- **`EvalIngest(req)`（严格发射前置防暂存污染，对齐 `gate/adapter.go`！）**：
  1. 经 `State.Get(ctx, KeyNeuronDomainState, &cur)` 加载 `domain.NeuronState`（`ErrStateNotFound` 视为零值）→ 调用 `domain.ApplyEvidence(cur, cfg, req.Input, req.LogicalNow)` 得到 `(next, dec, err)`；
  2. **仅当映射结果为 `OutcomeNeuronFire` 时**（`NoFire`/`SuppressedCooldown`/`Revoked` 允许 `DownstreamID`/`OperationID` 为空，含 `Weight == 0`！），**在调用 `State.Set(ctx, KeyNeuronDomainState, next)` 之前**依次校验：
     - 非空白 `req.DownstreamID`（及通过 `protocol.OutboxEnvelope.Validate()` 路由校验）；
     - 预检 `admitFire()` 读取 `KeyActorEnvelope` 验证 `!env.Control.Revoked && (len(env.Outbox) == 0 || (len(env.Outbox) < 2 && env.Control.PendingBurst < 2))`——任一不满足直接返回 `actorrt.ErrPreconditionFailed`（或参数错），**绝不调用 `State.Set` 污染暂存缓冲！**
  3. 通过后再调用 `State.Set(ctx, KeyNeuronDomainState, next)`（**绝不调用 `State.Save`**）并返回 `(outcome, dec, nil)`；
- `EvalRevoke(req)`：加载 `KeyNeuronDomainState` → 若已 `cur.Revoked && req.NewAuthzEpoch == cur.AuthzEpoch` 返回 `OutcomeNeuronRevokeNoOp`；否则调用 `domain.OnRevoke(cur, req.NewAuthzEpoch, req.LogicalNow)` → `State.Set(ctx, KeyNeuronDomainState, next)` → 返回 `OutcomeNeuronRevokeApplied`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actor/gen/neuron/neuron_actor_test.go`（含 `TestNeuronActor_Adversarial`，Probe 1–5）**：
   - **Probe 1（同回合原子 Outbox + `InMemoryBus` 闭环）**：投递多条弱信号跨越阈值，验证 `NeuronActor` 在单次 `SaveAtomic` 中同时提交 `KeyActorEnvelope`、`KeyNeuronDomainState` 与 Outbox，经 `InMemoryBus` 投递至假下游并完成 `AckOutbox`；
   - **Probe 2（`cooldown` 节流零重发 + 新证据/辟谣 100% 吸收）**：激发后在 `CooldownMuteFor` 内投递强正/负证据，断言 Outbox 零新增、`SuppressedCount` 递增，且重新读取 `KeyNeuronDomainState` 验证新证据完整落盘；
   - **Probe 3（撤权零激发 + `AuthzEpoch` 回退拦截）**：`Revoke` 后投递超高权重事件断言零 Outbox、`LastActionFired == false` 且证据仍落盘；`Revoke` 传更小 `AuthzEpoch` 报错；
   - **Probe 4（双键原子回滚、发射前置防污染与 SQLite 冷重启持久性）**：注入 `FailNextSave` 验证 `NeuronControl` 与 `domain.NeuronState` **同时回滚**；触发 `OutcomeNeuronFire` 但传入空白 `DownstreamID` 或 Outbox 已满突发上限（`PendingBurst == 2`）→ 返回错误且验证 `KeyActorEnvelope` 与 `KeyNeuronDomainState` **均零脏态污染**；经 `SQLiteStateManager` 冷重启后完整恢复 `Evidence`/`LastFiredAt`/`Revoked`/未消账 Outbox；
   - **Probe 5（`//go:build formal` 正向 0s 缓存与负控变异阻断）**：`neuron_formal_test.go` 中 `TestNeuronActor_Formal_TLC` 经 `tlcrunner.VerifyCached` 验证命中 `proofs.lock.json` 0s 跳过（通过 `tools/formallock`）；`TestNeuronActor_NegativeControl_FireWhileRevoked` 变异仅移除 `Neuron.tla` 中 `OutcomeNeuronFire` `BranchRequire` 的 `~Revoked` 合取项（保留 `(Len(outbox) = 0 \/ (PendingBurst < 2))`），断言真实 TLC 捕获 `Inv_RevokedNeverFiresEmit` 违例；执行 `go run ./scripts/verify-tla.go --write` 与 `go run ./scripts/check-go-quality.go --full`，确认四大 TLA+ 模型热态 **0s 跳过**、总耗时 `< 30s` 全绿。
