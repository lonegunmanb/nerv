# 分片 051：同 `unitID` `cutover` 神经生产热更新、`watch update` 与控制面 API

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §6.2、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md)、[../stage6/039-reflex-cooldown-and-mirrored-watch-tree.md](../stage6/039-reflex-cooldown-and-mirrored-watch-tree.md) 以及 [../stage6/040-server-auth-and-directory-rest-api.md](../stage6/040-server-auth-and-directory-rest-api.md)。
> **前置依赖**：Stage 4（`027`/`028`）、Stage 6（`039`/`040`/`042`）、Stage 7（`048` `StaleCheck`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 零 TLA+ 漂移、数据库无关、零 `nib`** 的方式落地经用户拍板的 **同 `unitID` `cutover` 神经生产热更新**（彻底解决“跑到一半的神经被删节点、重命名节点或改条件”的难题，保持 `unitID`、目录归属与可见性不变）：

1. **引擎 `cutover` 热更新内核（`internal/runtime/engine/cutover.go`）**：
   - `(*Engine).CutoverUnit(ctx, unitID, sourcePath, newPlan) (CutoverResult, error)` 按 `unitID` 以每键容量 1 通道信号量串行化（`no_ctx_call_under_lock` 100% 合规！）；
   - **前置校验零扰动**：验证单元为 `ACTIVE` 且先构造新 `replay.NewExprEvaluator(newPlan)`，失败直接返回错误，对运行中旧版零扰动；
   - **四项核心 `cutover` 语义**：
     1. **递增 `AuthzEpoch++`**：持久化更新 `UnitRecord.{AuthzEpoch, PlanRevision, SourcePath, UpdatedAt}`（完整保留 `DirPath`/`Visibility`/`CreatedAt`），同时使旧版在途 Speed 1 `judge` 经 `048` `StaleCheck` 自动归为 `JudgeOutcomeStale` 安全丢弃；
     2. **旧未决 `gate`/`timeout` 干净作废（零孤儿！）**：清理该单元旧 `gate` 持久化半格状态、撤权旧 `timeout` 并删除待触发 `TimeoutDueReminder`（无论新版是否删节点、重命名或改 `require` 槽位，绝无孤儿状态与幽灵超时告警！）；
     3. **在途 `reflex` 100% 保留回执吸收（宪法原则 V）**：仅对旧代次在途 `reflex` 调用 `OnRevoke(newEpoch)`——已 `DISPATCHED`/`RECONCILING`/`UNKNOWN` 的在途写动作**继续 100% 吸收回执与只读对账绝不失忆**，但绝不借旧代次发起任何新 `Execute`；
     4. **`cooldown` 绝对不应期完整保留**：不清除 `reflex_cooldown` 状态键，新版同名 `(unitID, reflexAddr, resourceKey)` 依然受剩余冷却窗口保护，防止热更新瞬间重复触发外部写动作！
   - **采集器平滑切换与失败回滚**：停止旧 `signal` 采集器并启动新 `newPlan.Signals` 采集器（若新采集器启动失败，回滚停止新采集器并恢复旧 `UnitRecord` 与旧采集器）；下一轮 `signal` 轮询自动把外部真实状态重新灌入新版 `gate`！
2. **`watch.Manager.UpdateUnit` 与 `SyncActive` 修订变化热重载（`internal/runtime/watch/manager.go`）**：
   - 新增 `UpdateUnit(ctx, unitID, srcBytes []byte) (WatchEntry, error)`：先离线单文件编译校验（失败零改盘、零扰动运行态），再备份旧文件并原子覆写 `active/<dir>/<unitID>.nerv.hcl`，若在线 `Loader` 实现窄接口 `UnitCutoverLoader` 则立即调用 `CutoverUnit`（失败自动从备份恢复旧磁盘文件！）；
   - `SyncActive(ctx)` 增量感知已加载 `unitID` 的磁盘 `PlanRevision` 变化：当离线 CLI 执行 `nerv watch update` 改盘后，运行中的守护进程在下一轮 `SyncActive` 自动调用 `CutoverUnit` 完成热重载！
3. **CLI 与 REST 控制面入口（`internal/cli/watch.go`、`internal/server/{dir_handlers.go,server.go}`）**：
   - `nerv watch update <unit-id> <file.nerv.hcl>`（拒绝 `--db-driver=memory`，退出码 `0`/`1`/`2`）；
   - `PUT /api/v1/units/{id}/source`（`CanOperate` 门禁、无权读 `404` 零泄露、必填审计理由 `>= 4` 字 + 二次确认 `confirm_unit_id == id`、已归档 `409`）。

- **绝对禁止事项**：
  - **严禁**删除或清空 `reflex_cooldown` 状态或抹除在途 `DISPATCHED`/`RECONCILING` `reflex` 记录；
  - **严禁**在 `internal/runtime/engine/`、`internal/runtime/watch/` 或 `internal/server/` 非测试源码中导入 SQLite 或 `nib`；
  - **严禁**在 `CutoverUnit` 或 `UpdateUnit` 持 `sync.Mutex` 期间调用任何 `ctx`/Store/Collector I/O。

---

## 2. 精确文件清单（共 9 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/engine/cutover.go` | `engine` | `ErrUnitNotFound`、`CutoverResult` 与 `(*Engine).CutoverUnit`（每键通道串行、双键清理 `gate`/`timeout`、保在途 `reflex` 与 `cooldown`、先停旧再启新采集器/回滚） |
| Create | `internal/runtime/engine/cutover_test.go` | `engine_test` | 删/重命名/同名续挂 `timeout` 零孤儿、在途 `reflex` 回执吸收、`cooldown` 保留、采集器失败回滚与 5 探针对抗矩阵 `TestCutoverHotUpdate_Adversarial` |
| Modify | `internal/runtime/watch/manager.go` | `watch` | `ErrWatchArchived`、`UnitCutoverLoader`、`UpdateUnit`（镜像子目录先验后写 + 失败备份恢复）与 `SyncActive` 修订变化热重载 |
| Modify | `internal/runtime/watch/manager_test.go` | `watch_test` | 新增 `UpdateUnit` 非法 HCL 零改盘、`CutoverUnit` 报错磁盘回滚与 `SyncActive` 热重载单测 |
| Modify | `internal/server/dir_handlers.go` | `server` | `UnitUpdater` 窄接口与 `PUT /api/v1/units/{id}/source`（`CanOperate`、二次确认、`404`/`403`/`409`/`400`） |
| Modify | `internal/server/server.go` | `server` | `ServerConfig` 增量可选 `Updater UnitUpdater` 并透传至 `DirHandler` |
| Modify | `internal/server/dir_handlers_test.go` | `server_test` | 基于 `ResponseRecorder` 新增 `PUT /api/v1/units/{id}/source` 鉴权/零泄露/二次确认单测 |
| Modify | `internal/cli/watch.go` | `cli` | 新增 `nerv watch update <unit-id> <file.nerv.hcl>` 子命令（支持 `--json`，禁 `memory` 驱动） |
| Modify | `internal/cli/server.go` | `cli` | `planAwareUnitLoader` 实现 `watch.UnitCutoverLoader`（保留 `opHandler` 注册新版 `reflex` 再调 `eng.CutoverUnit`）并注入 `ServerConfig.Updater: watchMgr` |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/engine/cutover.go`

- 显式声明哨兵错误：`var ErrUnitNotFound = errors.New("engine: unit not found")`；
- `CutoverResult`：`UnitID`、`OldPlanRevision`、`NewPlanRevision`、`OldAuthzEpoch`、`NewAuthzEpoch`、`CanceledGates`、`CanceledTimeouts`、`RevokedInFlightReflexes`、`PreservedCooldowns`；
- 精确执行步骤（持该 `unitID` 容量 1 通道信号量，锁外执行 I/O）：
  1. 校验 `newPlan != nil` 与 `Store.GetUnit(ctx, unitID)`（不存在 → `ErrUnitNotFound`，已归档 → `ErrUnitArchived`）；
  2. 先构造 `newEval, err := replay.NewExprEvaluator(newPlan)`（失败直接返回，零影响旧版！）；
  3. 计算 `newEpoch := rec.AuthzEpoch + 1`，在内存摘出旧采集器 ID 列表；
  4. **固定顺序先停旧采集器 → 再启新 `newPlan.Signals` 采集器**（杜绝新旧共享 `unitID + ":" + sig.Address` 时冲突！）：若任一新采集器启动失败，回滚停止已启新采集器并尝试重启旧采集器——若回滚重启旧采集器亦失败，返回 `errors.Join(startErr, rollbackErr)` 且**不修改 `UnitRecord` 与旧状态**（Fail-Closed 供运维/冷重启恢复！）；
  5. 调用 `Store.UpsertUnit(ctx, updatedRec)` 写入 `AuthzEpoch = newEpoch`、`PlanRevision = newPlan.PlanRevision`、`SourcePath = sourcePath`（保留 `DirPath`/`Visibility`/`CreatedAt`），**成功后立即在短锁内更新 `e.units[unitID].AuthzEpoch = newEpoch`**（先于第 6 步清理，彻底消除清理期间旧 Speed 1 `judge` `StaleCheck` 回流竞态窗口！）；
  6. 扫描 `Store.ListActors` 中属于 `unitID` 的实例并彻底清理双键与提醒：
     - `gate`：经 `sm := Store.StateManager("gate", actorID)` 调用 `sm.Remove(ctx, gate.KeyGateDomainState)` 与 `sm.Remove(ctx, actorrt.KeyActorEnvelope)` → `sm.Save(ctx)`，并调用 `Store.DeleteReminder(ctx, "gate", actorID, actorrt.DefaultAckReminderName)`，同步驱逐内存中该单元缓存的 `GateActor` 与 `ExpectedDigests`，递增 `CanceledGates`；
     - `timeout`：尽力调用 `TimeoutActor.Revoke(ctx, newEpoch)` 后，经 `sm := Store.StateManager("timeout", actorID)` 调用 `sm.Remove(ctx, timeout.KeyTimeoutDomainState)` 与 `sm.Remove(ctx, actorrt.KeyActorEnvelope)` → `sm.Save(ctx)`，并删除 `timeout.TimeoutDueReminder` 与 `actorrt.DefaultAckReminderName` 双提醒（同步驱逐内存 `TimeoutActor` 缓存）——既彻底消除已删 `timeout` 的幽灵告警，又确保**新版保留的同名 `timeout` 从 `TimeoutIdle` 干净续挂不被 `TimeoutRevoked` 墓碑锁死！** 递增 `CanceledTimeouts`；
     - `reflex`：仅对非终态在途相（`PhaseDispatched`/`PhaseReconciling`，以及若存在的 `PhaseIdle`）且 `st.Causal.AuthzEpoch < newEpoch` 调用 `ReflexActor.OnRevoke(ctx, newEpoch)`，递增 `RevokedInFlightReflexes`（按 `021` 规约，`PhaseDispatched`/`PhaseReconciling` 保持原相 100% 继续吸收在途回执与只读对账，绝不删除状态且绝不发起新 `Execute`！）；
     - `reflex_cooldown`：**原样保留不删不改**，统计 `PreservedCooldowns`；
  7. 短锁原子切换 `e.units[unitID]` 为 `(newPlan, newEval, newEpoch, newCollectorIDs)`。

### 3.2 `internal/runtime/watch/manager.go`、`internal/cli/server.go` 与 `internal/server/dir_handlers.go`

- `watch.Manager`：
  - 冻结唯一归档哨兵错误：`var ErrWatchArchived = errors.New("watch: unit is already archived")`；
  - 新增 `type UnitCutoverLoader interface { CutoverUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error }`（由 `internal/cli/server.go` 的 `planAwareUnitLoader` 实现并加编译期断言 `var _ watch.UnitCutoverLoader = (*planAwareUnitLoader)(nil)`：先将新版 `plan.Providers`/`plan.Reflexes` 注册至 `pluginActionRouter` 且**不清空旧 `opHandler` 供在途 `Reconcile` 使用**，再调用 `eng.CutoverUnit` 并适配 `(CutoverResult, error) -> error`；同时在 `cli/server.go` 向 `server.ServerConfig` 注入 `Updater: watchMgr`！）；
  - 维护 `m.loadedRev map[string]string`（在 `AddWithOptions`/`UpdateUnit`/`SyncActive` 写入 `plan.PlanRevision`，在 `archiveLocked` 中删除）；
  - `UpdateUnit(ctx, unitID, srcBytes)`（持 `opSem`）：
    1. 校验 `ValidateUnitID(unitID)`、`Units.GetUnit(ctx, unitID)`（不存在 → `ErrWatchNotFound`、已 `ARCHIVED` → `ErrWatchArchived`）；
    2. 经 `activeFilePath(m.rootDir, rec.DirPath, unitID)` 定位镜像子目录中的 `targetPath`（兼容 `/ops/ci` 等任意目录！）；`compileWatchBytes(filepath.Base(targetPath), srcBytes)` 离线全量编译校验（含 `[NERV001]`–`[NERV007]` 与 `ModuleResolver`），失败直接报错零改盘；
    3. 读取旧文件内容作内存备份 → 原子写入 `targetPath`（同目录临时文件 + `os.Rename`）；
    4. 若 `m.loader` 实现 `UnitCutoverLoader` 调用 `CutoverUnit(ctx, unitID, targetPath, plan)`（失败则把旧备份字节级原样写回 `targetPath` 并返回错误！）；否则更新 `UnitRecord.{PlanRevision: plan.PlanRevision, UpdatedAt}` 落盘；更新 `m.loadedRev[unitID] = plan.PlanRevision`；
  - `SyncActive(ctx)`：对已加载 `unitID`，若磁盘重新编译所得 `plan.PlanRevision != m.loadedRev[unitID]` 且 `m.loader` 实现 `UnitCutoverLoader`，自动调用 `CutoverUnit` 并更新 `m.loadedRev[unitID]`（无缝桥接离线 `nerv watch update` 与运行中守护进程！）；
- `PUT /api/v1/units/{id}/source`（`dir_handlers.go`）：
  - `http.MaxBytesReader(w, r.Body, 256<<10)`，请求体 `{ "confirm_unit_id", "reason", "source_hcl" }`；
  - 先校验 `confirm_unit_id == id`、`len(strings.TrimSpace(reason)) >= 4`、`strings.TrimSpace(source_hcl) != ""`（否则 `400`）；
  - 查 `UnitRecord` 并经 `resolveDirAccess` 评估：`!unitExists || !dirExists || !dec.CanRead` → 通用 `404`；`!dec.CanOperate` → `403`；`ARCHIVED` → `409`；`Updater == nil` → `503`；
  - 调用 `Updater.UpdateUnit`（映射 `errors.Is(err, watch.ErrWatchArchived)` → `409 conflict`，编译校验失败 → `400 invalid_argument`，成功返回 `200` + `WatchEntry`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/runtime/engine/cutover_test.go`（含 `TestCutoverHotUpdate_Adversarial`，Probe 1–3）**：
   - **Probe 1（删节点/重命名节点/同名 `timeout` 续挂零孤儿 + 下一轮 `signal` 自动对齐现实）**：
     - v1 规则下喂入事件使 `PR #42` 处于 `gate "old_gate"` `1/2` 且 `timeout "wait_30m"` + `timeout "keep_timeout"` 均 `ARMED` → 执行 `CutoverUnit` 切至 v2（删除 `wait_30m`、保留同名 `keep_timeout` 改时长为 `15m`、将 `old_gate` 重命名为 `new_gate` 并新增条件）：
       - 断言 `CanceledGates == 1`、`CanceledTimeouts == 2`、推进测试时钟 `40m` 调用 `TickNow` **零幽灵超时触发**；
       - 下一轮 `signal` 喂入当前真实状态后，断言 `PR #42` 干净进入 `new_gate`、**同名 `keep_timeout` 从 `TimeoutIdle` 正常重新武装（不被 `TimeoutRevoked` 锁死！）** 并触发新版 `reflex`！
   - **Probe 2（在途 `reflex` 100% 吸收回执 + `cooldown` 冷却期完整保留）**：
     - v1 规则下使 `PR #41` 处于 `PhaseDispatched` 在途、`PR #40` 刚成功进入 `5m` `cooldown` → 执行 `CutoverUnit` 切至 v2：
       - 断言 `PR #41` 随后到达的 `OutcomeSucceeded` 回执被 100% 吸收转入 `PhaseSucceeded`（零失忆、零二次 `Execute`！）；
       - `+2m` 投递 `PR #40` 抖动触发 → 断言依然被 `cooldown` 拦截（`SuppressedCount++`、零重复外部动作！）；
       - 若存在旧版在途 Speed 1 `judge`，`CutoverUnit` 后返回被 `StaleCheck` 丢弃为 `JudgeOutcomeStale`。
   - **Probe 3（非法新配置零扰动与新采集器启动失败回滚）**：
     - 新配置启动采集器报错 → 断言旧 `UnitRecord.AuthzEpoch`/`PlanRevision` 保持不变、旧采集器恢复运行；对已 `ARCHIVED` 单元调用 `CutoverUnit` 返回 `ErrUnitArchived`。
2. **`internal/runtime/watch/manager_test.go` & `internal/server/dir_handlers_test.go`（Probe 4 & 5）**：
   - **Probe 4（`watch.UpdateUnit` 先验后写/失败备份恢复、`SyncActive` 离线更新热重载与 `PUT /units/{id}/source` 门禁）**：
     - `UpdateUnit` 传入含 `[NERV006]` 明文密钥的 HCL → 返回错误且磁盘旧文件字节级未变；`CutoverUnit` 返回错误时磁盘 `.nerv.hcl` **字节级恢复为旧备份**；
     - 离线 `UpdateUnit` 写入新版本后，在线 `SyncActive` 检测到 `PlanRevision` 变化自动触发 `CutoverUnit`；
     - `ResponseRecorder` 验证 `PUT /api/v1/units/{id}/source` 无权读返回字节级一致 `404`、`Viewer` 返回 `403`、缺二次确认返回 `400`、已归档返回 `409`、`Operator` 二次确认返回 `200`；
   - **Probe 5（`nerv watch update` CLI、`planAwareUnitLoader` 路由接线与全局门禁收口）**：
     - 验证 `nerv watch update` 拒绝 `--db-driver=memory`（退出码 `2`）且 SQLite 模式正常更新；验证 `planAwareUnitLoader.CutoverUnit` 更新 `pluginActionRouter` 支持 v2 新 `reflex` 且 `cli/server.go` 注入非 `nil` `ServerConfig.Updater`；
     - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、零 SQLite 导入、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
