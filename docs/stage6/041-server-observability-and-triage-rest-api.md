# 分片 041：`internal/server` 全局总览、双模式反射拓扑与动作人工裁决 REST API

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §3–§5、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md)、[038-directory-store-and-authz-policy.md](./038-directory-store-and-authz-policy.md)、[039-reflex-cooldown-and-mirrored-watch-tree.md](./039-reflex-cooldown-and-mirrored-watch-tree.md) 以及 [040-server-auth-and-directory-rest-api.md](./040-server-auth-and-directory-rest-api.md)。
> **前置依赖**：Stage 6（`038` `store`/`authz`、`039` `cooldown`、`040` `internal/server` 中间件与目录评估辅助）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在零 TLA+ 变更（`G = 0`）、100% 数据库无关（零 SQLite 导入、零 `nib` 导入）的前提下，为 `nerv-01`（神经总览）、`nerv-02`（双模式反射拓扑）与 `nerv-03`（动作与人工裁决）冻结完整观测与运维 REST 契约：

1. **引擎只读快照与受控人工裁决（`internal/runtime/engine/observe.go`）**：
   - 在 `package engine` 新增独立文件 `observe.go`（零膨胀既有 `engine.go`，100% 遵守 `no_ctx_call_under_lock`），提供 `SnapshotUnit`（输出 5 列拓扑节点/边、聚合态 `×N` 计数、单实例透视快照与 `cooldown` 剩余时长/抑制计数）、`ListActionSnapshots`（覆盖含已退役单元在内的全部 `reflex` 与 `cooldown` 历史）、`TriageAction`（仅对 `PhaseUnknown`/`PhaseManualReview` 开放「确认已生效 / 标记中止 / 强制单次补发」，先落审计再执行、已撤权严禁 `force_retry`！）与 `RevokeUnit`。
2. **观测与裁决 REST 处理器（`internal/server/observe_handlers.go`）**：
   - 通过窄接口 `RuntimeObserver` 解耦 `engine.Engine`，复用 `040` 的 `resolveDirAccess` 与 `WriteNotFound`；
   - 提供 `GET /api/v1/overview`、`GET /api/v1/units/{id}/topology`（聚合态与 `?instance=...` 单实例透视）、`GET /api/v1/actions`、`POST /api/v1/actions/triage`（必填审计理由 + `confirm_operation_id` 二次确认）与 `POST /api/v1/units/{id}/revoke`（必填理由 + `confirm_unit_id` 二次确认）；
   - 所有只读接口严格按当前主体裁剪结果，所有无权直访均返回通用 `404` 零信息泄露；写运维接口（`triage`/`revoke`）严格要求 `CanOperate`（无权读 `404`，可读无操作权 `403`）。

- **绝对禁止事项**：
  - **严禁**修改 `contracts/actors/reflex_spec.go` 或打破 `021` `ReflexActor` 的 TLA+ 不变量（`Inv_RevokedNeverStartsNewExecute`）；
  - **严禁**对非 `PhaseUnknown`/`PhaseManualReview` 的动作执行 `TriageAction`，或对 `Revoked == true` 的动作执行 `force_retry`；
  - **严禁**在 `internal/server/observe_handlers_test.go` 中使用真实 TCP `httptest.NewServer`（统一采用进程内 `httptest.ResponseRecorder`）。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/engine/observe.go` | `engine` | `UnitSnapshot`/`ActionSnapshot`/`TriageRequest`/`TriageAuditRecord` 与 `(*Engine).SnapshotUnit`/`ListActionSnapshots`/`TriageAction`/`RevokeUnit` |
| Create | `internal/server/observe_handlers.go` | `server` | `RuntimeObserver` 窄接口、`ObserveHandler`（`overview`、`topology`、`actions`、`triage`、`revoke`）与 `RegisterObserveRoutes` |
| Create | `internal/server/observe_handlers_test.go` | `server_test` | 基于 `httptest.ResponseRecorder` + 真实 `MemStore`/`Engine` 联调的 5 探针对抗矩阵 `TestServerObserveTriage_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/engine/observe.go`（只读快照 + 审计先行的受控裁决）

- 哨兵错误：`ErrInvalidTriageState`、`ErrActionRevoked`、`ErrActionNotFound`、`ErrUnitNotFound`、`ErrUnitAlreadyArchived`；
- **拓扑与实例快照（`SnapshotUnit(ctx, unitID)`）**：
  - 读取 `Store.GetUnit(ctx, unitID)`（不存在返回 `(_, false, nil)`）；若单元活跃且在内存 `e.units` 中存在已编译 `plan`，据此构建 5 列拓扑骨架（`Col 0: signal`、`Col 1: gate`、`Col 2: timeout`、`Col 3: reflex`、`Col 4: retire`）及有向边（`edge_kind`: `"event"`/`"state"`/`"feedback"`/`"retire"`），并附带只读多文件列表 **`SourceFiles []SourceFileSnapshot \`json:"source_files,omitempty"\``**（每项含 `name`/`path`/`size_bytes`/`line_count`/`content`：当 `rec.SourcePath` 为单个 `.nerv.hcl` 文件时返回 1 项，当为 `--config-dir` 多文件模块目录时按 `name` 字典序读取该目录下全部 `*.nerv.hcl` 文件；严格有界：单文件 `<= 256 KiB`、单单元总计 `<= 1 MiB`、`<= 64` 文件且拒绝符号链接越界；受 `CanRead` 保护且 `[NERV006]` 已静态禁止明文密钥，零密钥泄露！）；
  - 扫描 `Store.ListActors` 中该 `unitID` 下的 `gate`、`timeout`、`reflex`、`reflex_cooldown` 状态，按 `resource_key` 聚合为 `[]InstanceSnapshot` 并统计每个拓扑节点的 `in_flight_count`、`active_cooldown_count` 与 `total_suppressed_cooldown`；
  - `InstanceSnapshot` 携带统一紧迫度等级 `UrgencyRank`（降序：`6 = UNKNOWN/MANUAL_REVIEW` > `5 = EXPIRED` > `4 = RECONCILING` > `3 = COOLDOWN` > `2 = ARMED/DISPATCHED` > `1 = GATE_PARTIAL` > `0 = IDLE/TERMINAL`）、`GateSlots`（`filled`/`total`/`missing_slots`/`tri_state`）、`TimeoutState`（`phase`/`remaining_ms`/`next_fire_at`）与 `ReflexState`（`phase`/`mode`/`operation_id`/`remote_ref`/`attempt`/`cooldown_remaining_ms`/`suppressed_cooldown_count`/`last_succeeded_at`/`revoked`/`updated_at`）。
- **动作快照（`ListActionSnapshots(ctx, unitIDs)`）**：
  - 仅扫描传入的已鉴权 `unitIDs`（由上层 `server` 经 `authz` 裁剪后传入，避免引擎层感知权限！），关联 `reflex.KeyReflexDomainState`（`reflex.PersistedReflexDomain`）、`CooldownRecord` 与 `TriageAuditRecord`（`Store.StateManager("reflex_triage", actorID)`，键 `"nerv:reflex:triage"`），计算 `EffectiveStatus` 并填充面向人类运维的 **`TriageGuidance`**（`TriggerSummary` 触发前因、`BlockReason` 为何暂停交由人工、`Checklist []string` 远端核查清单与前置条件核对项），确保 `nerv-03` 零黑话直出前因后果与决策依据：
    - `PhaseUnknown` → `"unknown"`、`PhaseManualReview` → `"manual_review"`、`PhaseReconciling` → `"reconciling"`、`PhaseDispatched` → `"dispatched"`；
    - `PhaseSucceeded` 且 `CheckCooldown(...) == true` → `"cooldown"`（附 `cooldown_remaining_ms` 与 `suppressed_cooldown_count`），否则 `"succeeded"`；
    - `PhaseAborted` 且 `st.LastError` 大小写不敏感包含 `"conflict"` / `"409"` / `"412"` → `"conflict_aborted"`，否则 `"aborted"`。
- **人工裁决（`TriageAction(ctx, req TriageRequest) (ActionSnapshot, error)`）**：
  - 冻结 `TriageRequest` 字段：`UnitID`、`ReflexAddr`、`ResourceKey`、`OperationID`、`Decision`（`"confirm_succeeded"` / `"abort"` / `"force_retry"`）、`Reason`、`OperatorType string`、`OperatorID string`（`engine` 绝不导入 `internal/authz`！）；
  - 锁外通过按 `actorID` 的单飞串行门（如 `triageSem` map，仅在取/放信号量时加短锁，锁内零 `ctx`/I/O）防并发双裁决；
  - 经 `Store.StateManager("reflex", actorID)` 精确读取 **`reflex.KeyReflexDomainState`（`reflex.PersistedReflexDomain{State, ActionSpec}`）** 与 **`actorrt.KeyActorEnvelope`（`actorrt.PersistedEnvelope[reflex.ReflexControl, struct{}]`，保留其 `Outbox`/`NextOutboxSeq` 字段零破坏！）**：
    1. 不存在或 `persisted.State.OperationID != req.OperationID` → 返回 `ErrActionNotFound`；
    2. `persisted.State.Phase != domain.PhaseUnknown && persisted.State.Phase != domain.PhaseManualReview` → 返回 `ErrInvalidTriageState`；
    3. 若 `req.Decision == "force_retry"`，**在落盘 `TriageAuditRecord` 之前**依次执行三重安全门禁（任一失败均零写入审计、零调用 `Runner.Execute`）：
       - **双撤权 + 归档门禁**：检查 `persisted.State.Revoked || env.Control.Revoked` 以及 `Store.GetUnit(ctx, req.UnitID)` 必须为 `ACTIVE`（已撤权或 `ARCHIVED` 返回 `ErrActionRevoked` → `409`）；
       - **零 `nib` Offload Fail-Closed 门禁（宪法原则 I & III）**：克隆 `retryReq := persisted.ActionSpec`（若 `e.runner.Kind() != "nib" && spi.RequireLocalSafe(retryReq.Execution) != nil`，返回 `ErrInvalidTriageState` → `409`，严禁借 `force_retry` 绕过本地安全围栏！）；
    4. **审计先行**：构造 `TriageAuditRecord { OperationID, Decision, Reason, OperatorType, OperatorID, DecidedAt: now }` 并经 `StateManager("reflex_triage", actorID)` `Set` + `Save(ctx)` 落盘；
    5. **终态对账收敛（不合成派发下游 `reflex.succeeded` / 不级联触发 `nerv { retire }`）**，并防御性取消任何残留的 `actors.ReflexRetryReminder`：
       - `"confirm_succeeded"`：原子更新 `persisted.State.Phase = PhaseSucceeded`、`LastSucceededAt = &now` 与 `env.Control.Phase = ReflexSucceeded` 并 `Save(ctx)`；若该 `reflex` 配置了 `CooldownNS > 0`，同步更新 `CooldownRecord.LastSucceededAt = now` 并 `Save(ctx)`；
       - `"abort"`：原子更新 `persisted.State.Phase = PhaseAborted` 与 `env.Control.Phase = ReflexAborted` 并 `Save(ctx)`；
       - `"force_retry"`：保留原 `persisted.State.OperationID` 不变（确保仍落回 `PhaseManualReview` 时可供下次裁决定位！），递增 `persisted.State.Attempt++`，仅将克隆的 `retryReq.Causal.OperationID` 覆写为确定性 `triageOpID := fmt.Sprintf("%s:triage:%d", persisted.State.OperationID, persisted.State.Attempt)`，调用 `e.runner.Execute(ctx, retryReq)` **单次有界执行（绝不自动循环重试！）**，依回执收敛至 `PhaseSucceeded`（并更新 `CooldownRecord`）、`PhaseAborted`（`ActionStatusConflict`）或留停 `PhaseManualReview`（其余失败/失联）并持久化。
- **紧急撤权（`RevokeUnit(ctx, unitID, reason)`）**：查 `Store.GetUnit` 若不存在返回 `ErrUnitNotFound`，若已 `ARCHIVED` 返回 `ErrUnitAlreadyArchived`，否则委托 `e.UnloadUnit(ctx, unitID, reason)`。

### 3.2 `internal/server/observe_handlers.go`（零泄露裁剪 + 二次确认门禁）

- 窄接口 `RuntimeObserver`：包含 `SnapshotUnit`、`ListActionSnapshots`、`TriageAction`、`RevokeUnit`（由 `*engine.Engine` 直接实现）。
- 冻结路由清单（`RegisterObserveRoutes(mux *http.ServeMux)`，所有 `POST` 路由强制 `http.MaxBytesReader(w, r.Body, 64<<10)`）：
  1. `GET /api/v1/overview`（可选 query `dir` 默认 `"/"`，可选 `limit` 默认 `50` 上限 `200`，非法 `dir`/`limit` 返回 `400`）：
     - 若显式传入 `dir != "/"`，先校验 `resolveDirAccess(ctx, st, p, dir, "")`，**`!exists || !dec.CanRead` 返回通用 `404`**；
     - 遍历匹配 `dir` 精确路径边界（`dir == "/" || u.DirPath == dir || strings.HasPrefix(u.DirPath, dir+"/")`）且当前主体对其 `CanRead == true` 的全部 `ACTIVE` 单元，聚合 5 张 KPI 卡（`active_units`、`in_flight_instances`、`pending_triage_actions`、`active_cooldowns`、`expired_timeouts`）与按 `UrgencyRank` 降序排列的 `in_flight` 雷达列表（仅包含 `UrgencyRank >= 1` 的运行中/待裁决/不应期实例，每项附带 `unit_id`、`dir_path` 与当前主体对该单元的 `can_operate` 布尔位）。
  2. `GET /api/v1/units/{id}/topology`（可选 query `instance`）：
     - 查询 `UnitRecord` 并经 `resolveDirAccess(ctx, st, p, rec.DirPath, rec.Visibility)` 评估；**`!unitExists || !dirExists || !dec.CanRead` 一律返回 `WriteNotFound(w)`（`404`）**；
     - `instance == ""` 返回 `mode: "aggregated"` + `nodes`/`edges`/`instances`；
     - `instance != ""` 返回 `mode: "xray"` + 同套 `nodes`/`edges` + 命中的 `xray` 单实例详情（若该 `instance` 在该单元下不存在返回 `404`）。
  3. `GET /api/v1/actions`（可选 query `dir` 默认 `"/"`、`unit_id`、`status`、`limit`）：
     - 与 `overview` 一致：仅当规范化 `dir != "/"` 时先校验 `resolveDirAccess`，`!exists || !CanRead` 返回 `404`（`dir == "/"` 或省略时逐单元按可读性裁剪，确保对 `/ops/ci` 可读的 `agent` 仍正常返回 `200`）；若显式指定 `unit_id` 且不存在或 `!CanRead` 返回 `404`；
     - 若 `status` 非空须为合法枚举（`manual_review`/`unknown`/`reconciling`/`cooldown`/`conflict_aborted`/`succeeded`/`aborted`/`dispatched`，非法返回 `400`）；
     - 仅拉取当前主体可读 `unitIDs` 的动作快照并按 `status` 过滤后返回（非 `nil` 数组）。
  4. `POST /api/v1/actions/triage`：
     - 请求体 `{ "unit_id", "reflex_addr", "resource_key", "operation_id", "confirm_operation_id", "decision", "reason" }`；
     - 先校验必填非空、`decision` 合法、`confirm_operation_id == operation_id`（二次确认一致！）与 `len(strings.TrimSpace(reason)) >= 4`（违例返回 `400 invalid_argument`）；
     - 查 `UnitRecord` 并评估访问权：**`!unitExists || !dirExists || !dec.CanRead` 返回通用 `404`；`!dec.CanOperate` 返回 `403 forbidden`**；
     - 调用 `Observer.TriageAction`：映射 `ErrActionNotFound` → `404`，`ErrInvalidTriageState` / `ErrActionRevoked` → `409 conflict`，成功返回 `200` + 更新后 `ActionSnapshot`。
  5. `POST /api/v1/units/{id}/revoke`：
     - 请求体 `{ "confirm_unit_id", "reason" }`；校验 `confirm_unit_id == id` 与 `len(strings.TrimSpace(reason)) >= 4`（否则 `400`）；
     - 查 `UnitRecord` 并评估访问权：**`!unitExists || !dirExists || !dec.CanRead` → `404`；`!dec.CanOperate` → `403`**；
     - 调用 `Observer.RevokeUnit`：映射 `ErrUnitAlreadyArchived` → `409 conflict`，成功返回 `200`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，全部基于 `httptest.ResponseRecorder`）

`internal/server/observe_handlers_test.go`（含 `TestServerObserveTriage_Adversarial`，顶部映射 Probe 1–5，零 TCP 监听）：

1. **Probe 1（跨视图零存在性泄露与 KPI 权限裁剪）**：
   - 建立 `/ops/ci`（`public`）与 `/sec/vault`（`private`）两条带在途 `gate` + `timeout` + `UNKNOWN` 动作的活跃神经；
   - 未授权 `user` 调用 `GET /api/v1/overview` 仅看到 `/ops/ci` 的 KPI 计数与在途实例，绝不计入 `/sec/vault`；
   - 未授权 `user` 直访 `GET /api/v1/units/sec-unit/topology`、`GET /api/v1/actions?unit_id=sec-unit`、`POST /api/v1/actions/triage`（对 `sec-unit`）与 `POST /api/v1/units/sec-unit/revoke`：断言四者均返回与真正不存在单元 **字节级一致的 `404`**；
   - `Viewer` 调用 `triage` 与 `revoke` 对可读 `/ops/ci` 单元返回 `403`。
2. **Probe 2（双模式拓扑与 `cooldown` 遥测一致性）**：
   - 使用真实 `engine.Engine` + `MemStore` 跑出 1 条含 `cooldown = "5m"` 的活跃神经：触发 `PR #42` 进入 `gate 1/2`、`PR #43` 完成 `reflex` 进入 `COOLDOWN`（且拦截 1 次抖动）；
   - 验证 `GET /api/v1/units/{id}/topology`（聚合态）返回准确 5 列节点、`in_flight_count` 与 `total_suppressed_cooldown == 1`；
   - 验证 `GET /api/v1/units/{id}/topology?instance=PR#42` 切入 `mode == "xray"` 并精准返回 `PR #42` 缺失槽位；查询不存在 `?instance=PR#999` 返回 `404`；`GET /api/v1/actions?status=cooldown` 精准命中 `PR #43` 及正值 `cooldown_remaining_ms`。
3. **Probe 3（人工裁决二次确认、`confirm_succeeded`/`abort`/`force_retry`、已撤权/已归档与零 `nib` Offload 拦截）**：
   - `confirm_operation_id != operation_id` 或 `reason` 少于 4 字符 → 返回 `400`；
   - 对 `PhaseSucceeded` 动作调用 `triage` → 返回 `409`；对 `Revoked == true` 或所属单元已 `ARCHIVED` 的 `PhaseUnknown` 动作调用 `force_retry` → 返回 `409`、零写入审计且 `Runner.Execute` 调用数仍为 `0`（严守宪法 V！）；
   - 对 `ActionSpec.Execution == spi.ExecutionComplexOffload` 的动作在非 `nib` 执行器上调用 `force_retry` → 返回 `409` 且 `Runner.Execute` 调用数为 `0`（严守宪法 I & III！）；
   - 对未撤权 `PhaseUnknown` 动作依次验证 `confirm_succeeded`（持久化 `TriageAuditRecord` + 转 `SUCCEEDED` + 更新 `CooldownRecord` + 不级联触发 `retire`）、`abort`（转 `ABORTED`）与 `force_retry`（保留原 `OperationID`、单次调用 `Runner.Execute` 并收敛终态，不循环重试）。
4. **Probe 4（紧急撤权二次确认与已归档幂等冲突）**：
   - `POST /api/v1/units/{id}/revoke` 缺 `confirm_unit_id` 或不匹配返回 `400`；`Operator` 二次确认通过后单元转 `ARCHIVED`；重复 `revoke` 返回 `409`。
5. **Probe 5（低耦合边界与全局门禁收口）**：
   - 断言 `internal/runtime/engine/observe.go` 零导入 `internal/authz`/`internal/server`/`modernc.org/sqlite`/`nib`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
