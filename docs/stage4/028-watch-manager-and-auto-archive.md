# 分片 028：`internal/runtime/watch` `.nerv/watches/` 动态托管与 `retire` 自动归档

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.6 & §6.2、[025-store-abstraction-and-sqlite-adapter.md](./025-store-abstraction-and-sqlite-adapter.md) 以及 [027-runtime-engine-and-persistent-reminders.md](./027-runtime-engine-and-persistent-reminders.md)。
> **前置依赖**：Stage 2（`010`/`015` `internal/lang`）、Stage 4（`025` `internal/store`、`027` `internal/runtime/engine`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片实现 v2.3 §5.6 的**动态一次性神经托管管理器 `internal/runtime/watch`**（100% 数据库无关，仅依赖 `store.UnitStore` 接口与可选 `UnitLoader` 回调，零 SQLite 导入、零 `nib` 导入），支撑 `nerv watch add/list`（`032`）以及守护进程运行期热加载与 `nerv { retire }` 自动归档卸载：

1. **防路径穿越的目录布局与单文件隔离编译**：管理 `<RootDir>/active/<unitID>.nerv.hcl` 与 `<RootDir>/archived/<unitID>.nerv.hcl`（附 `<unitID>.meta.json`）；动态托管神经明确为**单文件自包含 `.nerv.hcl` 模块**，`Add` 与 `SyncActive` 统一经 `lang.LoadSourceBytes(filename, src)` + `lang.CompileModule` 单文件隔离编译（严禁对 `active/` 目录调用 `lang.CompileDir` 导致跨单元块合并冲突，零临时目录 I/O！），校验未过前绝不落盘。
2. **并发串行化、启动恢复与热加载（`SyncActive`）**：以容量 1 的 `opSem chan struct{}`（支持 `ctx.Done()`，遵守 `no_ctx_call_under_lock`）串行化 `Add`/`SyncActive`/`Archive`；`SyncActive` 内部调用非重入辅助函数 `archiveLocked` 自愈崩溃残留文件，绝不自死锁且绝不重新激活已归档单元。
3. **`nerv { retire }` 幂等自动归档与 `SourcePath` 同步（`Archive`）**：直接挂载到 `027` `EngineConfig.OnUnitRetired`，先校验 `Units.GetUnit` 存在性（不存在零文件系统改动返回 `ErrWatchNotFound`），再原子迁移文件、仅在缺失时写 `.meta.json`、并同步更新 `UnitStore` 的 `SourcePath` 为 `archived/<unitID>.nerv.hcl`。

- **绝对禁止事项**：
  - **严禁**导入 `modernc.org/sqlite`、`database/sql`、`internal/runtime/local` 或任何 `nib` 包；
  - **严禁**对 `<RootDir>/active/` 调用 `lang.CompileDir`（必须逐文件 `lang.LoadSourceBytes` + `lang.CompileModule`）；
  - **严禁**在持 `sync.Mutex` 期间调用任何接受 `ctx` 的方法（遵守 `tmgocheck` `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/watch/manager.go` | `watch` | `UnitLoader`、`WatchEntry`、`ManagerOptions`、`ValidateUnitID`、`NewManager`、`Add`/`SyncActive`/`Archive`/`List`（含 `opSem` 与 `archiveLocked`，拆小函数满足 `funlen <= 80`） |
| Create | `internal/runtime/watch/manager_test.go` | `watch_test` | 热加载、离/在线 `Add`、`retire` 归档与 `SourcePath` 同步、并发 `-race`、路径穿越/损坏文件对抗与 5 探针对抗矩阵 `TestWatchManager_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 核心契约、防路径穿越校验与并发串行化（`internal/runtime/watch/manager.go`）

- 哨兵错误：`ErrInvalidUnitID`、`ErrWatchAlreadyExists`、`ErrWatchNotFound`、`ErrNilLoader`；
- 解耦接口与 DTO（切片/map 零 `omitempty`）：
  ```go
  type UnitLoader interface {
      LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error
      UnloadUnit(ctx context.Context, unitID, reason string) error
  }

  type WatchEntry struct {
      UnitID       string           `json:"unit_id"`
      PlanRevision string           `json:"plan_revision"`
      Status       store.UnitStatus `json:"status"`
      SourcePath   string           `json:"source_path"`
      RetireReason string           `json:"retire_reason,omitempty"`
      AuthzEpoch   uint64           `json:"authz_epoch"`
      CreatedAt    time.Time        `json:"created_at"`
      UpdatedAt    time.Time        `json:"updated_at"`
      ArchivedAt   *time.Time       `json:"archived_at,omitempty"`
  }

  type ManagerOptions struct {
      RootDir    string               // 必填，如 ".nerv/watches"
      Units      store.UnitStore      // 必填（数据库无关）
      Registry   *lang.SchemaRegistry // 必填
      Loader     UnitLoader           // 可选：守护进程传入 *engine.Engine；离线 CLI `watch add` 传 nil
      NibEnabled bool                 // 默认 false，严格遵循无 nib Fail-Closed
      Now        func() time.Time     // 可注入测试时钟，nil 回退 time.Now
  }
  ```
- **并发纪律**：`Manager` 持有容量 1 的 `opSem chan struct{}`（在 `Add`/`SyncActive`/`Archive` 入口以 `select { case m.opSem <- struct{}{}: defer func() { <-m.opSem }() case <-ctx.Done(): return ..., ctx.Err() }` 获取，零 `sync.Mutex` 持锁跨 `ctx` 调用！）与 `m.mu sync.Mutex`（仅短促保护内存 `m.loaded map[string]bool`）；
- `ValidateUnitID(id string) error`：匹配正则 `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`，禁止含 `".."`、禁止以 `"."` 结尾，且按 `strings.ToUpper(strings.Split(id, ".")[0])` 拒绝全部 Windows 保留设备名（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`，含 `CON.v1` 变体），违例返回 `ErrInvalidUnitID`；
- **单文件隔离编译辅助 `compileWatchBytes(filename string, src []byte)`**：统一调用 `lang.LoadSourceBytes(filename, src)` + `lang.CompileModule(loaded, m.reg, lang.ValidateOptions{NibEnabled: m.nibEnabled})`，有诊断错误或 `plan == nil` 立即 fail-closed 返回错误；
- **`Add(ctx, srcPath, unitID string) (WatchEntry, error)`**（持 `opSem`）：
  1. 校验 `ctx.Err()`、`os.Stat(srcPath)` 为常规文件（`!info.IsDir()`）且后缀为 `.nerv.hcl`；若 `unitID == ""` 取去后缀文件名，执行 `ValidateUnitID(unitID)`；
  2. 查 `Units.GetUnit(ctx, unitID)`、磁盘 `active/<unitID>.nerv.hcl` 与 **`archived/<unitID>.nerv.hcl`**：任一存在返回 `ErrWatchAlreadyExists`；
  3. 读取 `srcPath` 字节并调用 `compileWatchBytes(unitID+".nerv.hcl", src)`，失败直接返回，**绝不触碰 `active/` 或 `Units`**；
  4. 原子写 `<RootDir>/active/<unitID>.nerv.hcl`（同目录临时文件 `Write` → `Sync` → `Close` → Windows 安全重命名）；
  5. 若 `m.loader != nil`：调用 `m.loader.LoadUnit(ctx, unitID, activePath, plan)`，失败时删除 `activePath` 回滚并返回错误；成功后记 `m.loaded[unitID] = true`，再查 `Units.GetUnit(ctx, unitID)` 若未由 `Loader` 写入则回填 `Units.UpsertUnit`（保障测试用假 `UnitLoader` 亦能一致查到记录）；
  6. 若 `m.loader == nil`（离线 CLI 模式）：直接 `Units.UpsertUnit(ctx, store.UnitRecord{UnitID: unitID, PlanRevision: plan.PlanRevision, SourcePath: activePath, Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: now, UpdatedAt: now})`（失败删 `activePath` 回滚）。
- **`SyncActive(ctx) ([]WatchEntry, error)`**（持 `opSem`，返回本轮**新加载**的按 `UnitID` 字典序排列的非 `nil` `[]WatchEntry`）：
  - 若 `m.loader == nil` 返回 `(nil, ErrNilLoader)`；
  - 读取 `<RootDir>/active` 目录：**若目录尚不存在（`errors.Is(err, fs.ErrNotExist)`）直接返回 `([]WatchEntry{}, nil)`**；
  - 按字典序遍历 `*.nerv.hcl`（单条损坏经 `errors.Join` 汇总，不阻断其他合法文件）：
    - 校验 `ValidateUnitID(unitID)`；
    - 查 `Units.GetUnit(ctx, unitID)`：若已为 `ARCHIVED`，调用内部 **`archiveLocked(ctx, unitID, rec.RetireReason)`** 将残留 `active` 文件迁入 `archived/` 并同步 `SourcePath`（零自死锁、绝不调用 `LoadUnit`！）；
    - 若 `m.loaded[unitID]` 已为真则跳过；否则读字节经 `compileWatchBytes` 编译并调用 `m.loader.LoadUnit`，记 `m.loaded[unitID] = true` 并追加至本轮返回列表。
- **`Archive(ctx, unitID, reason string) error`**（持 `opSem` 委托 `archiveLocked(ctx, unitID, reason)`）：
  1. 校验 `ctx.Err()` 与 `ValidateUnitID(unitID)`；
  2. **先查 `rec, ok, err := m.units.GetUnit(ctx, unitID)`**：若 `!ok` 立即返回 `ErrWatchNotFound`（零文件系统改动！）；
  3. 若 `active/<unitID>.nerv.hcl` 存在，创建 `archived/` 并原子迁移至 `archived/<unitID>.nerv.hcl`；**仅当 `archived/<unitID>.meta.json` 不存在时**原子写出（若 `rec.Status == ARCHIVED` 沿用 `rec.RetireReason` 与 `*rec.ArchivedAt`，确保重复调用与崩溃自愈均保留原始元数据！）；
  4. 调用 `m.units.ArchiveUnit(ctx, unitID, reason, now)`，随后重读 `rec`：若 `rec.SourcePath != archivedPath`，写 `rec.SourcePath = archivedPath` 并调用 `m.units.UpsertUnit(ctx, rec)` 保持 `CreatedAt`/`Status`/`RetireReason`/`ArchivedAt`/`AuthzEpoch` 不变；清理 `delete(m.loaded, unitID)`。
- **`List(ctx) ([]WatchEntry, error)`**：委托 `Units.ListUnits(ctx)` 映射为按 `UnitID` 字典序的非 `nil` `[]WatchEntry`（已归档条目准确呈现 `archived/<unitID>.nerv.hcl` 路径！）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/watch/manager_test.go`（含核心单测与 `TestWatchManager_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（离线 `Add` → 在线 `SyncActive` → `Archive` 幂等与 `SourcePath` 同步）**：
   - 空目录 `SyncActive` 返回 `([]WatchEntry{}, nil)`，`Loader == nil` 时返回 `ErrNilLoader`；
   - 离线 `Add` 合法 v2.3 §5.6 神经 → 在线 `Manager` 首次 `SyncActive` 返回该新条目、二次 `SyncActive` 返回空切片（不重复 `LoadUnit`）；在线 `Add` 后立即 `SyncActive` 同样不重复加载；
   - `Archive` 后断言文件迁入 `archived/`、`List()` 与 `Units.GetUnit` 的 `SourcePath` 均为 `archived/<id>.nerv.hcl`、重复 `Archive` 幂等返回 `nil` 且保留原始 `.meta.json`；并发 `Add`/`SyncActive`/`Archive` 在 `-race` 下零竞态。
2. **Probe 2（路径穿越、Windows 保留名与重名/已归档复活拦截）**：
   - `ValidateUnitID` 拦截 `"../escape"`、`"a/b"`、`"a\\b"`、`"CON"`、`"con.v1"`、`"foo."`、`".hidden"`、超 64 字符 ID；
   - 对已活跃、`UnitStore` 已归档、或仅磁盘 `archived/<id>.nerv.hcl` 存在的同 `unitID` 再次 `Add` 均返回 `ErrWatchAlreadyExists`；对不存在 `unitID` 调用 `Archive` 返回 `ErrWatchNotFound` 且零文件改动。
3. **Probe 3（崩溃自愈与单条损坏不连坐）**：
   - `UnitStore` 已为 `ARCHIVED` 但 `active/<id>.nerv.hcl` 仍残留 → `SyncActive` 调用 `archiveLocked` 自愈迁入 `archived/` 并同步 `SourcePath`，**绝不调用 `LoadUnit`**；
   - `active/` 中同时放 2 个合法独立单文件（含同名 `gate` 块验证彼此隔离不冲突！）+ 1 个畸形 HCL → `SyncActive` 加载 2 个合法文件并返回畸形文件错误。
4. **Probe 4（编译/加载失败零脏文件回滚）**：
   - `Add` 传入目录、`[NERV006]` 明文密钥或无 `nib` 下的 `task` 规则 → 返回错误且 `active/` 与 `UnitStore` 零残留；
   - `Loader.LoadUnit` 返回错误 → `Add` 清理 `active/<unitID>.nerv.hcl` 零残留。
5. **Probe 5（与真实 `027` `Engine` 联调 + 全局质检收口）**：
   - 将 `Manager.Archive` 接入真实 `027` `EngineConfig.OnUnitRetired`（基于 `store.NewMemStore()` 零 SQLite 耦合），喂入事件触发 `nerv { retire }` 验证磁盘文件迁入 `archived/` 且 `List()` 反映新 `SourcePath`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib` 导入、`no_ctx_call_under_lock` 与 `-race` 全绿 `< 30s`。
