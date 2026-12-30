# 分片 032：`cmd/nerv` 扩展 `nerv watch` 与 `nerv server --dev`（Step 2 里程碑闭环）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.2 & §5.6 & §6.2、[../stage3/024-cli-nerv-validate-plan-replay.md](../stage3/024-cli-nerv-validate-plan-replay.md) 以及 [025-store-abstraction-and-sqlite-adapter.md](./025-store-abstraction-and-sqlite-adapter.md)–[031-provider-sofa-runs.md](./031-provider-sofa-runs.md)。
> **前置依赖**：Stage 3（`024` `cmd/nerv` + `internal/cli`）、Stage 4（`025`–`031`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在全仓唯一用户交付二进制 **`cmd/nerv`** 下扩展 `nerv watch add/list` 与 `nerv server --dev` 无头本地守护进程，通过 `025` `store.Registry` 实现**数据库无关的 `--db-driver`/`--dsn` 装配**（默认 `sqlite`，预留 `postgres` 扩展点，零 SQLite 硬编码泄漏到运行时内核），完整点亮七步路线图 **Step 2（单向接单闭环 `GitHub → nerv → sofa`，零大模型、零 `nib`）**：

1. **数据库与插件装配扩展（`internal/cli/root.go`）**：扩展 `Options` 支持注入 `StoreRegistry *store.Registry`、`Providers *plugin.Registry`、`Secrets plugin.SecretResolver`、`HTTPClient *http.Client` 与 `Now func() time.Time`；提供 `DefaultStoreRegistry()`（注册 `"sqlite"` 与 `"memory"`，严防 typed-nil）、`DefaultProviderRegistry()` 与无冲突分层辅助 `buildSchemaRegistry`（先注册 `Providers.RegisterSchemas`，再补齐非冲突的 Step 1/offload Schema，彻底杜绝与 `024` `DefaultStep1Registry()` 重复冲突）。
2. **动态一次性神经托管子命令（`internal/cli/watch.go`）**：交付 `nerv watch add <file.nerv.hcl>` 与 `nerv watch list`（显式拒绝短命离线 CLI 误用 `--db-driver=memory`，严格遵循 `024` 的 `0`/`1`/`2` 退出码与 `ExitError.Silent` 契约）。
3. **无头本地守护进程与按单元配置路由（`internal/cli/server.go`）**：交付 `nerv server --dev`，装配 `store.Store`、`LocalCASBlobStore`、`LocalCollectorHost`/`LocalActionRunner`（通过薄 `pluginActionRouter` + `planAwareUnitLoader` 在每个单元加载期合并 `plan.Providers`+`plan.Reflexes` 构造真实 `cfgJSON` 并缓存 `plugin.ActionHandler`，彻底避免启动期空 `cfgJSON` 崩溃并支持冷重启 `Reconcile`！）、`engine.Engine` 与 `watch.Manager`（`OnUnitRetired` 仅对非 `"static"` 托管单元委托 `watchMgr.Archive`）。
4. **Step 2 端到端闭环验收（`internal/cli/step2_e2e_test.go`）**：基于 `httptest.NewServer` 假 GitHub + 假 `sofa` 跑通 `watch add` → `server --dev` 接单 → 回帖防回声 → 停机冷重启零重发 → `retire` 自动归档全链路。

- **绝对禁止事项**：
  - **严禁**在 `cmd/` 下新增除 `cmd/nerv` 外的第二个二进制；
  - **严禁**在 `nerv server --dev` 中暴露 HTTP/WS WebUI 端口（留给 Step 4 / Stage 6，且须先过 Google Stitch UI Design Gate）；
  - **严禁**引入任何 `nib` 包或发起真实公网请求。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/cli/root.go` | `cli` | 扩展 `Options`、提供 `DefaultStoreRegistry()` / `DefaultProviderRegistry()` / 无冲突 `buildSchemaRegistry()` 并挂载 `watch` 与 `server` 子命令 |
| Create | `internal/cli/watch.go` | `cli` | `nerv watch add <file>` 与 `nerv watch list`（通过 `store.Registry` 打开持久化存储、禁用 `--db-driver=memory`、`--nib` 默认 `false`、`--json`） |
| Create | `internal/cli/server.go` | `cli` | `nerv server --dev`（`pluginActionRouter` 按单元 `cfgJSON` 路由、`planAwareUnitLoader`、`--db-driver`/`--dsn`、优雅停机） |
| Create | `internal/cli/step2_e2e_test.go` | `cli_test` | Step 2 假 GitHub/`sofa` 端到端接单、双标记防回声、杀进程冷重启零重发、`--db-driver` 切换与 5 探针对抗矩阵 `TestStep2CLI_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/cli/root.go` 扩展（无冲突 Schema 分层 + 防 typed-nil）

- `Options` 新增可选字段（零值均回退安全默认）：
  ```go
  StoreRegistry *store.Registry       // nil 时使用 DefaultStoreRegistry()
  Providers     *plugin.Registry      // nil 时使用 DefaultProviderRegistry()
  Secrets       plugin.SecretResolver // nil 时使用 plugin.NewEnvSecretResolver("")
  HTTPClient    *http.Client          // nil 时由 Provider 默认客户端兜底；测试注入 httptest 客户端
  Now           func() time.Time      // nil 时回退 time.Now
  ```
- `DefaultStoreRegistry() *store.Registry`：
  - 注册 `"sqlite"`：显式写 `s, err := local.OpenSQLiteStore(ctx, dsn); if err != nil { return nil, err }; return s, nil`（严防失败时返回 typed-nil `(*local.SQLiteStore)(nil)` 导致非 nil `store.Store` 接口！）；
  - 注册 `"memory"`：返回 `store.NewMemStore(), nil`；未注册 `"postgres"` 返回 `store.ErrDriverNotFound`；
- `DefaultProviderRegistry() *plugin.Registry`：注册 `github.NewProvider()` 与 `sofa.NewProvider()`；
- **无冲突 `buildSchemaRegistry(opts Options, providers *plugin.Registry) (*lang.SchemaRegistry, error)`**：
  - 若 `opts.Registry != nil` 直接返回 `opts.Registry`；
  - 否则新建空白 `reg := lang.NewSchemaRegistry()`，**先调用 `providers.RegisterSchemas(reg)`**，随后仅注册 `reg.Lookup` 中尚未存在的剩余 Step 1/offload Schema（如 `nib_inspect_repo`、`nib_run_task`、Step 3 `github_pr_state`/`github_merge_pr` 占位），并将 `DefaultStep1Registry()` 统一复用于同一分层实现，彻底杜绝重复注册报错！

### 3.2 `internal/cli/watch.go`

- `nerv watch add <file.nerv.hcl>`（`cobra.ExactArgs(1)`）：
  - 标志：`--id`（可选覆盖 `unitID`）、`--state-dir`（默认 `".nerv"`）、`--db-driver`（默认 `"sqlite"`）、`--dsn`（空且 `driver == "sqlite"` 时默认 `filepath.Join(stateDir, "nerv.db")`）、`--nib`（默认 `false`）、`--json`（默认 `false`）；
  - **显式拒绝 `--db-driver=memory`**（短命离线 CLI 退出即丢弃内存 `UnitRecord` 会导致与磁盘 `active/` 脱节，返回 `ExitUsageOrValidationError (2)`；SQLite 模式依赖 `005` `WAL` + `busy_timeout=5000` 安全并发写入运行中守护进程）；
  - 通过 `StoreRegistry.Open(ctx, driver, dsn)` 打开 `store.Store`（`defer st.Close()`），构造离线 `watch.NewManager(..., Loader: nil)` → `mgr.Add(ctx, file, id)`；
  - 精确退出码映射：`watch.ErrInvalidUnitID`/`watch.ErrWatchAlreadyExists`/编译校验错/非法标志 → `ExitUsageOrValidationError (2)`；`store.ErrDriverNotFound`/I/O 错 → `ExitRuntimeError (1)`；已向 stdout/stderr 输出结构化内容时置 `ExitError.Silent = true`；成功输出 `watch.WatchEntry` JSON（`SetEscapeHTML(false)`）或文本摘要并返回 `0`。
- `nerv watch list`（`cobra.NoArgs`）：
  - 标志：`--state-dir`、`--db-driver`、`--dsn`、`--json`（同样拒绝 `--db-driver=memory` 返回退出码 `2`）；
  - 打开 `store.Store`（`defer st.Close()`）→ `mgr.List(ctx)`；`--json` 输出非 `nil` JSON 数组并返回 `0`。

### 3.3 `internal/cli/server.go`（`pluginActionRouter` + `planAwareUnitLoader` + 优雅停机）

- `nerv server`（`cobra.NoArgs`）：
  - 标志：`--dev`（bool，Step 2 必填；`!--dev` 返回退出码 `2`）、`--config-dir`、`--state-dir`（默认 `".nerv"`）、`--db-driver`（默认 `"sqlite"`）、`--dsn`（`sqlite` 默认 `<state-dir>/nerv.db`）、`--watch-sync-interval`（默认 `2s`，拒绝 `<= 0`）、`--reminder-interval`（默认 `500ms`，拒绝 `<= 0`）、`--nib`（默认 `false`）、`--origin-id`（默认 `"nerv"`，无效返回退出码 `2`）、`--trusted-bot-id`（`StringSlice`）；
- **按单元配置的插件桥接（彻底消除启动期空 `cfgJSON` 崩溃）**：
  1. `st, err := storeReg.Open(ctx, driver, dsn)`（`defer st.Close()`）、`blobs, err := local.NewLocalCASBlobStore(filepath.Join(stateDir, "blobs"))`、`echoGuard, err := plugin.NewEchoGuard(...)`、`deps := plugin.ProviderDeps{Secrets, Echo, HTTPClient, Now}`；
  2. `LocalCollectorHost`：按 `(provider, signalType)` 注册薄 `local.PollFactory` 适配器，透传 `spec`（含已编译块属性 `ConfigJSON`）至 `p.NewPoller(spec, deps)`；
  3. **`pluginActionRouter`（实现 `local.ActionHandler`）+ `planAwareUnitLoader`（包装 `*engine.Engine` 实现 `watch.UnitLoader`）**：
     - 启动期为每个已注册 Provider 的每个 `KindReflex` 在 `LocalActionRunner.RegisterHandler` 上注册轻量 `pluginActionRouter`（**启动期绝不以空 `cfgJSON` 调用 `p.NewActionHandler`！**）；
     - 每当 `planAwareUnitLoader.LoadUnit(ctx, unitID, src, plan)` 被调用（覆盖 `--config-dir` 静态加载与 `watchMgr.SyncActive` 热加载，均发生在 `eng.Recover(ctx)` 之前！），将 `plan.Providers` 与 `plan.Reflexes` 的块属性（`base_url`/`token_ref`/`repo`/`origin_id`/`run_id`）合并为规范 `cfgJSON`，提前调用 `p.NewActionHandler(actionType, cfgJSON, deps)` 构造并缓存该动作的 `plugin.ActionHandler`；
     - `Execute(ctx, req)`：查找对应已缓存 handler，登记有界 FIFO `opHandler[req.Causal.OperationID]` 后委托 `h.Execute(ctx, req)`；
     - `Reconcile(ctx, operationID, remoteRef)`：先查 `opHandler[operationID]`；冷重启未命中时回退至已加载单元预缓存的 handler（按 `remoteRef` 匹配对应配置）委托 `h.Reconcile(ctx, operationID, remoteRef)`；
  4. `EngineConfig.OnUnitRetired` 守卫：仅当 `unitID != "static"` 时委托 `watchMgr.Archive(ctx, unitID, reason)`（不污染静态 `--config-dir` 目录）。
- **确定性启动与优雅停机时序**：
  1. 若 `--config-dir != ""`：经 `lang.CompileDir` 编译并经 `planAwareUnitLoader.LoadUnit(ctx, "static", configDir, plan)` 加载（校验失败返回退出码 `2`）；
  2. 调用 `watchMgr.SyncActive(ctx)` 加载 `.nerv/watches/active/` 下全部活跃一次性神经；
  3. 调用 `eng.Recover(ctx)` 完成冷重启恢复；
  4. 调用 `eng.Start(ctx)`，按 `watchSyncInterval` 周期调用 `watchMgr.SyncActive(ctx)` 直至 `ctx.Done()`；
  5. 收到 `ctx.Done()`（SIGINT/SIGTERM）：用 `shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second); defer cancel()` 依次执行 `eng.Stop(shutdownCtx)` → `collectors.Close(shutdownCtx)` → `st.Close()`，返回退出码 `0`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`internal/cli/step2_e2e_test.go`（含 Step 2 里程碑端到端验收与 `TestStep2CLI_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（Step 2 完整闭环 `GitHub → nerv → sofa` + 双标记防自激回声）**：
   - 启动 `httptest.NewServer` 假 GitHub REST 与假 `sofa` REST；
   - 通过 `cli.Execute` 执行 `nerv watch add` 投放规则并 `nerv watch list --json` 验证状态为 `ACTIVE`；
   - 启动 `nerv server --dev`（注入 `opts.HTTPClient`、`opts.Secrets`、`--trusted-bot-id=nerv-bot`）：验证 `pluginActionRouter` 正确将 `.nerv.hcl` 中的假 `base_url` 与 `token_ref` 注入 `github_comment_issue` 与 `sofa_new_run`；假 GitHub 吐出用户评论 `@themachine fix` → 断言假 `sofa` 收到恰好 1 次 `POST /api/v1/runs`（含 `envs` 与确定性 `run_id`）、假 GitHub 收到恰好 1 次带双标记回帖 → 下一轮轮询返回该 Bot 回帖 → **断言被 `EchoGuard` 过滤，零二次 `sofa` 创建、零无限回帖循环！**
2. **Probe 2（`--db-driver` 数据库无关切换、无冲突 Schema 与 Fail-Closed）**：
   - `--db-driver=postgres`（未注册）返回退出码 `1` 并包含 `store.ErrDriverNotFound`；
   - `nerv watch add`/`list` 传入 `--db-driver=memory` 返回退出码 `2`；`nerv server --dev --db-driver=memory` 不创建 `.db` 文件完整跑通启动与停机；
   - 缺失 `--dev`、无效 `--origin-id="bad--id"`、`--watch-sync-interval=0` 或无 `--nib` 时添加 `task` 规则均返回退出码 `2`；验证 `buildSchemaRegistry` 零冲突。
3. **Probe 3（`nerv { retire }` 动态热加载与自动归档闭环）**：
   - `nerv server --dev` 运行期间调用 `nerv watch add`（WAL + `busy_timeout` 并发安全写入 SQLite）投放 v2.3 §5.6 串联神经 → 守护进程经 `watchSyncInterval` 自动热加载 → 假 `sofa` 返回 `SUCCEEDED` → 自动触发下一棒 `sofa_new_run` → 命中 `retire` 后自动归档至 `.nerv/watches/archived/`，`nerv watch list --json` 显示 `status == "ARCHIVED"`。
4. **Probe 4（杀进程冷重启零重发恢复）**：
   - 在 SQLite 模式下完成一笔 `GitHub → sofa` 接单后取消 `serverCtx` 模拟停机 → 以同一 `--state-dir` 重新启动 `nerv server --dev` 并再轮询两轮 → 断言假 `sofa` `POST /api/v1/runs` 计数**仍为 `1`（零重发！）**。
5. **Probe 5（单二进制红线与 Stage 4 全量质检收口）**：
   - 验证 `cmd/` 下仍仅有 `cmd/nerv` 唯一入口；执行 `go run ./scripts/check-go-quality.go --full`，确认零 `nib`、零 CGo、三大 TLA+ 模型 **0s 缓存跳过** 与全部单测 `< 30s` 全绿通过（**Step 2 里程碑圆满达成！**）。
