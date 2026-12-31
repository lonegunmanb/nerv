# 分片 039：`reflex` 激发后绝对不应期（`cooldown`）与 `watch` 磁盘镜像目录树

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../stage2/011-lang-external-primitive-blocks.md](../stage2/011-lang-external-primitive-blocks.md)、[../stage2/018-domain-reflex-guard-kernel.md](../stage2/018-domain-reflex-guard-kernel.md)、[../stage3/021-actor-reflex-spec-and-tla.md](../stage3/021-actor-reflex-spec-and-tla.md)、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md)、[../stage4/028-watch-manager-and-auto-archive.md](../stage4/028-watch-manager-and-auto-archive.md) 以及 [038-directory-store-and-authz-policy.md](./038-directory-store-and-authz-policy.md)。
> **前置依赖**：Stage 2（`011`/`015`/`018`）、Stage 3（`021`）、Stage 4（`027`/`028`/`032`）、Stage 6（`038`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 向后兼容 Stage 1–5** 且 **零 TLA+ 模型变更（`G = 0`）** 的方式落地两项核心业务能力：

1. **`reflex` 激发后绝对不应期（`cooldown`）**：
   - 在 `internal/lang` 为 `reflex` 块新增可选 `cooldown` 时长属性（同步放行于 `decodeExternalKernelAttr` 与 `isExternalNonBusinessAttr`），编译落入 `PlanExternalNode.CooldownNS`（纳入 `.nervplan` SHA-256）；
   - 在纯领域层 `internal/actor/reflex/domain`（100% 通过 `tools/hookspurity` `HP001`–`HP005`，零 `time.Now()`）新增 `CheckCooldown`、`DecisionSuppressedCooldown`、`ReflexState.LastSucceededAt` 与 `RequireSnapshot.{Cooldown, LastSucceededAt}`；在 `internal/actor/gen/reflex/adapter.go` 将 `DecisionSuppressedCooldown` 映射至既有 `OutcomeDispatchAborted`（复用既有 `ReflexAborted` 转移，零 TLA+ 漂移！）；
   - 在 `internal/runtime/engine` 按 `(unitID, reflexAddr, resourceKey)` 经 `Store.StateManager("reflex_cooldown", ...)` 调用 `Set` + `Save(ctx)` 持久化 `LastSucceededAt` 与 `SuppressedCount`（耐杀进程冷重启！），处于绝对不应期内时新到达的抖动触发确定性抑制（零外部写副作用）。
2. **`watch` 磁盘镜像目录树、`Archive` 子目录清理与跨目录移动**：
   - 升级 `internal/runtime/watch` 将 `<RootDir>/active/<dir>/<unitID>.nerv.hcl` 与数据库 `UnitRecord.DirPath` 精确镜像（根目录 `"/"` 保持 `<RootDir>/active/<unitID>.nerv.hcl` 100% 兼容 `028`！），新增 `AddWithOptions`、`MoveUnit`、`filepath.WalkDir` 递归 `SyncActive`（跨子目录同名 `unitID` 冲突前置检测），同步升级 `archiveLocked` 支持子目录归档与空目录清理；
   - 在 `internal/cli/watch.go` 增量支持 `nerv watch add --dir /ops/ci --visibility internal` 与 `nerv watch list --dir /ops/ci`（精确路径边界匹配，绝不误匹配 `/ops2`）。

- **绝对禁止事项**：
  - **严禁**破坏 `018` `EvaluateAndDispatch` 或 `028` `Add(ctx, srcPath, unitID)` 的既有导出函数签名，或修改 `contracts/actors/reflex_spec.go`；
  - **严禁**在 `internal/actor/reflex/domain` 中调用 `time.Now()` 或导入 `internal/spi`/`context`（必须 0 告警通过 `tools/hookspurity`）；
  - **严禁**绕过 `store.NormalizeDirPath` 直接拼接磁盘路径。

---

## 2. 精确文件清单（共 10 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/lang/block_external.go` | `lang` | `reflex` 块在 `decodeExternalKernelAttr` 与 `isExternalNonBusinessAttr` 中解码可选 `cooldown` 时长（拒绝 `< 0`） |
| Modify | `internal/lang/plan.go` | `lang` | `PlanExternalNode` 增量添加 `CooldownNS int64 \`json:"cooldown_ns,omitempty"\`` |
| Modify | `internal/actor/reflex/domain/reflex.go` | `domain` | 新增 `DecisionSuppressedCooldown`、`CheckCooldown`、`ReflexState.LastSucceededAt` 与 `RequireSnapshot.{Cooldown,LastSucceededAt}` |
| Modify | `internal/actor/reflex/domain/reflex_test.go` | `domain_test` | 新增绝对不应期单测与 `TestReflexDomain_Adversarial` 补充（零 `time.Now()`、时钟回拨 fail-closed） |
| Modify | `internal/actor/gen/reflex/adapter.go` | `reflex` | 在 `EvalDispatch` 将 `domain.DecisionSuppressedCooldown` 映射至 `actors.OutcomeDispatchAborted`（零 TLA+ 变更） |
| Modify | `internal/runtime/engine/engine.go` | `engine` | 经 `Store.StateManager("reflex_cooldown", ...)` `Set`+`Save` 持久化 `CooldownRecord` 并注入 `RequireSnapshot` |
| Modify | `internal/runtime/watch/manager.go` | `watch` | `AddOptions`/`AddWithOptions`、`MoveUnit`、子目录 `archiveLocked` + 剪枝、递归 `SyncActive`（含重名冲突检测）与 `WatchEntry.{DirPath,Visibility}` |
| Modify | `internal/runtime/watch/manager_test.go` | `watch_test` | 镜像子目录 `AddWithOptions`、递归 `SyncActive` 重名冲突、子目录 `Archive`/崩溃自愈与 `MoveUnit` 对抗测试 |
| Modify | `internal/cli/watch.go` | `cli` | `watch add` 新增 `--dir`/`--visibility`，`watch list` 新增 `--dir` 精确边界筛选 |
| Create | `internal/runtime/engine/cooldown_test.go` | `engine_test` | `reflex` 负 `cooldown` 编译报错、高频抖动绝对不应期抑制 + SQLite 冷重启保持与到期放行对抗测试 |

---

## 3. 保姆级实现细则

### 3.1 `reflex` 绝对不应期契约（`lang` → `reflex/domain` → `adapter` → `engine`）

- **`internal/lang`**（`block_external.go` & `plan.go`）：
  - 在 `decodeExternalKernelAttr` 解码 `reflex` 块可选字符串属性 `cooldown`（`time.ParseDuration`，拒绝 `< 0` 或非法格式并报诊断错；缺省 `0`），同时在 `isExternalNonBusinessAttr` 中加入 `case "cooldown": return kind == KindReflex`（避免 `validateExternalAttrs` 误报 `Unknown attribute`！）；写入 `PlanExternalNode.CooldownNS = int64(d)`。
- **`internal/actor/reflex/domain/reflex.go`**（纯 Speed 0，零 `time.Now()`）：
  - 新增常量：`DecisionSuppressedCooldown DecisionKind = "SUPPRESSED_COOLDOWN"`；
  - `ReflexState` 增量字段：`LastSucceededAt *time.Time \`json:"last_succeeded_at,omitempty"\``（值接收者 `Clone()` 深拷贝该指针！）；
  - `RequireSnapshot` 增量字段：`Cooldown time.Duration \`json:"cooldown,omitempty"\``、`LastSucceededAt *time.Time \`json:"last_succeeded_at,omitempty"\``；
  - 纯函数 `CheckCooldown(lastSucceededAt *time.Time, cooldown time.Duration, logicalNow time.Time) (suppressed bool, remaining time.Duration)`：`cooldown <= 0 || lastSucceededAt == nil || logicalNow.IsZero()` → `(false, 0)`；`elapsed := logicalNow.UTC().Sub(lastSucceededAt.UTC())`；`elapsed < 0` Fail-Closed 返回 `(true, cooldown)`；`elapsed < cooldown` 返回 `(true, cooldown - elapsed)`；否则 `(false, 0)`；
  - `EvaluateAndDispatch`：Level 1 授权校验之后、Level 2 `ConditionMet` 之前检查 `CheckCooldown`；命中抑制置 `next.Phase = PhaseAborted`、`next.OperationID = causal.OperationID`、`next.Causal = causal`、`next.UpdatedAt = &now`，返回 `ReflexDecision{Kind: DecisionSuppressedCooldown, Reason: "suppressed_cooldown"}`；
  - `OnReceipt(OutcomeSucceeded)` 与 `OnReconcileResult(ReconcileConfirmedSucceeded)` 写入 `next.LastSucceededAt = &now`。
- **`internal/actor/gen/reflex/adapter.go`**：
  - `EvalDispatch` 将 `case domain.DecisionAbort, domain.DecisionSuppressedCooldown:` 统一映射为 `outcome = actors.OutcomeDispatchAborted` 并原样返回 `decision`（使 `ReflexActor` 原子转入 `ReflexAborted` 且零 Outbox 重试循环！）。
- **`internal/runtime/engine/engine.go`**：
  - 持久化 `CooldownRecord { LastSucceededAt time.Time; SuppressedCount uint64; UpdatedAt time.Time }` 存于 `sm, err := Store.StateManager("reflex_cooldown", encodeActorID(unitID, reflexAddr, key))`（键 `"nerv:reflex:cooldown"`，每次更新均须依次调用 `sm.Set` + **`sm.Save(ctx)`**！）；
  - `reflex.succeeded` 时更新 `LastSucceededAt = now` 并 `Save`；派发新 `ReflexDispatchReq` 前若 `node.CooldownNS > 0` 读取 `CooldownRecord` 注入 `RequireSnapshot`；当 `EvaluateAndDispatch` 返回 `resp.Kind == domain.DecisionSuppressedCooldown` 时（仅新抑制，at-least-once 重试返回 `DecisionNoOp` 不重复计数！），递增 `SuppressedCount` 并 `Save`。

### 3.2 `watch` 磁盘镜像目录树、子目录 `Archive` 与 `MoveUnit`（`internal/runtime/watch/manager.go`）

- `WatchEntry` 增量字段：`DirPath string \`json:"dir_path"\``、`Visibility store.Visibility \`json:"visibility,omitempty"\``；`ManagerOptions` 增量可选字段：`Dirs store.DirectoryStore`；
- `activeFilePath(rootDir, dirPath, unitID string) (string, error)`：`normDir == "/"` → `<rootDir>/active/<unitID>.nerv.hcl`，`normDir == "/ops/ci"` → `<rootDir>/active/ops/ci/<unitID>.nerv.hcl`；
- **`AddWithOptions(ctx, opts)`**（原 `Add` 委托 `DirPath: "/"`）：
  - 校验 `Units.GetUnit`、`archived/<unitID>.nerv.hcl` 与 `activeFilePath` 均不存在；创建目标父目录并原子落盘；
  - 若 `m.loader != nil`：调用 `LoadUnit` 成功后**重读 `rec`**，只要 `rec.DirPath != normDir || rec.Visibility != opts.Visibility` 即经 `Units.UpsertUnit` 回写（保留 `CreatedAt`/`AuthzEpoch`/`Status`，绝不丢失目录与可见性！）；
- **`SyncActive(ctx)`**（递归 `filepath.WalkDir` + 重名冲突前置检测）：
  - 按相对路径字典序遍历 `<RootDir>/active/` 下所有 `*.nerv.hcl`，维护 `seenUnitIDs := map[string]string{}`；
  - 对每个文件反推 `dirPath` 经 `store.NormalizeDirPath` 校验：
    1. **在跳过 `m.loaded[unitID]` 之前**，先检查 `seenUnitIDs[unitID]` 是否已出现以及 `Units.GetUnit` 中已有活跃记录是否 `rec.DirPath != dirPath`——任一命中即通过 `errors.Join` 记录 `ErrWatchAlreadyExists` 冲突错误，**绝不覆写原单元 `DirPath`/`SourcePath` 且不阻断其他合法文件**！
    2. 若 `rec.Status == ARCHIVED`：调用内部 `archivePathLocked(ctx, unitID, filePath, rec.RetireReason)` 将子目录残留文件迁入 `archived/<unitID>.nerv.hcl` 并清理空子目录；
    3. 新加载单元调用 `LoadUnit` 后同样重读 `rec` 同步 `rec.DirPath = dirPath`（保留 `Visibility`/`CreatedAt`/`AuthzEpoch`）；
- **`archiveLocked` / `archivePathLocked`**（彻底支持子目录归档）：
  - 按 `activePath`（优先）→ `activeFilePath(m.rootDir, rec.DirPath, unitID)` → `rec.SourcePath`（若位于 `<rootDir>/active/` 下）定位源文件，原子迁至 `<rootDir>/archived/<unitID>.nerv.hcl` 后，向上逐级清理 `<rootDir>/active/` 下的空子目录（**绝不删除 `active/` 目录本身**）；
- **`MoveUnit(ctx, unitID, targetDirPath string) (WatchEntry, error)`**（持 `opSem`）：校验活跃态、原子迁移文件并清理空旧子目录、确保目标祖先目录存在、更新 `UnitRecord.{DirPath,SourcePath,UpdatedAt}`（运行中神经零中断！）；
- **`internal/cli/watch.go`**：`watch add` 校验 `--dir`（`store.NormalizeDirPath`）与 `--visibility`（合法三值或空，非法返回退出码 `2`）；`watch list --dir` 校验 `--dir` 并按精确边界 `normDir == "/" || entry.DirPath == normDir || strings.HasPrefix(entry.DirPath, normDir+"/")` 筛选（绝不误匹配 `/ops2`！）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actor/reflex/domain/reflex_test.go`（Probe 1 & 3）**：
   - `CheckCooldown` 覆盖：`cooldown <= 0`、窗口内 `(true, remaining)`、`elapsed == cooldown` 放行、乱序回拨 `elapsed < 0` Fail-Closed 抑制；`EvaluateAndDispatch` 返回 `DecisionSuppressedCooldown` + `PhaseAborted`；`Clone()` 深拷贝 `LastSucceededAt`；`tools/hookspurity` 0 告警。
2. **`internal/runtime/engine/cooldown_test.go`（Probe 1, 4 & 5）**：
   - 验证非法 `cooldown = "-1s"` 在 `lang` 编译期报错；
   - 配置 `cooldown = "5m"`，模拟高频抖动（`rising #1 -> SUCCEEDED` → `+1m #2` → `+2m #3` → `+6m #4`）：断言 `#2`/`#3` 经 `adapter.go` 转 `ReflexAborted` 且 `SuppressedCount == 2`（`Execute == 1`），`+6m` 后 `#4` 正常放行（`Execute == 2`）；
   - **SQLite 冷重启保持不应期**：`#1` 成功后关闭重开 `Engine #2`，`+2m` 投递 `#2` 仍被精准抑制零重发。
3. **`internal/runtime/watch/manager_test.go`（Probe 2, 3 & 4）**：
   - 离线与在线（`Loader != nil`）`AddWithOptions` 写入 `/ops/ci` 均精准保留 `DirPath == "/ops/ci"` 与 `Visibility`；
   - **跨子目录同名 `unitID` 冲突**：`active/a/u.nerv.hcl` 与 `active/b/u.nerv.hcl` 同时存在（以及已加载 `/a/u` 后新放入 `/b/u`）→ `SyncActive` 返回冲突错且不覆盖 `/a/u`；
   - **子目录 `Archive` 与崩溃自愈**：对 `/ops/ci` 下单元执行 `Archive` 断言迁入 `archived/<id>.nerv.hcl` 且清理空 `active/ops/ci` 目录（保留 `active/`）；`SyncActive` 自动治愈已 `ARCHIVED` 单元在 `active/ops/ci/` 下的残留文件；
   - `MoveUnit` 原子迁移 `/ops/ci` → `/ops/sofa`、对已 `ARCHIVED` 单元报错、拦截 `--dir "../bad"` 及验证 `watch list --dir /ops` 不误匹配 `/ops2`。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认 `hookspurity`、`no_ctx_call_under_lock`、零 `nib`、三大 TLA+ 0s 缓存跳过与全单测 `< 30s` 全绿通过。
