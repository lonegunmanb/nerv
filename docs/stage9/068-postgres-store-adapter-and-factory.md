# 分片 068：纯 Go PostgreSQL `store.Store` 适配器与全量 CLI 双驱动切换

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[067-db-migration-engine-and-cli.md](./067-db-migration-engine-and-cli.md)、[../../internal/store/store.go](../../internal/store/store.go)、[../../internal/store/storetest/conformance.go](../../internal/store/storetest/conformance.go)、[../../internal/cli/root.go](../../internal/cli/root.go)、[../../internal/cli/server.go](../../internal/cli/server.go) 与 [../../internal/cli/watch.go](../../internal/cli/watch.go)。
> **前置依赖**：Stage 9（`067` `internal/store/migrate`、`SQLDBOpener` 与 `nerv db migrate`）。
> **工作量预算**：`C=4, B=3, L=0 (server.go/watch.go 各 ~10 行委派调用), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片正式兑现 `nerv`“数据库无关”架构承诺，基于 **100% 纯 Go 驱动 `github.com/jackc/pgx/v5/stdlib`（零 CGo！）** 实现完整的 `internal/store/postgres` 适配器，并将其无缝注册至 `DefaultStoreRegistry()` 与 `DefaultDBOpeners()`，使**所有目前使用 SQLite 的位置（`nerv server`、`nerv watch add/list/update`、`nerv db migrate/status`）全面同时支持 SQLite 与 PostgreSQL**：

1. **纯 Go PostgreSQL `store.Store` 完整实现（`internal/store/postgres/{store.go,state.go,dirs.go}`）**：
   - 使用 `pgx/v5/stdlib` 打开连接池（默认 `MaxOpenConns=16`、`MaxIdleConns=4`、`ConnMaxLifetime=30m`），完整实现 `store.Store` 全部 19 个精确方法：
     - 元信息与生命周期：`Driver() string`（返回 `"postgres"`）、`Close() error`；
     - 状态与游标：`StateManager(actorType, actorID)`（完整实现 `Get`/`Set`/`Remove`/`Contains`/`Save`/`Flush`）、`ListActors`、`LoadCursor`/`SaveCursor`（以 `[]byte(cursor)` ↔ `string` 读写 `BYTEA` 列，无损支持含 `\x00` 字节的 `storetest` 不透明游标！）；
     - 单元与提醒：`UpsertUnit`、`GetUnit`、`ListUnits`、`ArchiveUnit`、`UpsertReminder`、`DeleteReminder`、`ListDueReminders`；
     - 目录与授权：`UpsertDirectory`、`GetDirectory`、`ListDirectories`、`UpsertGrant`、`DeleteGrant`、`ListGrants`；
   - 严格使用 `$1, $2, ...` 参数化占位符、`ON CONFLICT ... DO UPDATE`（保留原始 `created_at`！）、64 位 `BIGINT`、`BYTEA` 与 `BOOLEAN`，100% 对齐 `067` 冻结的 PostgreSQL Schema；
   - **生产 Fail-Closed 迁移门禁**：`Open(ctx, dsn)` 默认调用 `migrate.RequireUpToDate(ctx, db, migrate.DialectPostgres)`——若目标库未初始化或版本低于当前二进制，立即拒绝启动并提示先执行 `nerv db migrate --db-driver postgres --dsn <dsn>`；另提供 `OpenWithOptions(ctx, dsn, OpenOptions{AutoMigrate: true})` 供集成测试按需自动迁移；
2. **全量 CLI 双驱动统一配置（`internal/cli/{root.go,db.go,server.go,watch.go,step2_e2e_test.go}`）**：
   - `DefaultStoreRegistry()` 注册 `"postgres"` 驱动（显式避免 typed-nil 返回！），`DefaultDBOpeners()` 注册 `"postgres"`（`sql.Open("pgx", dsn)` + `PingContext`）；
   - 在 `internal/cli/db.go` 提供包内共享辅助函数 `resolveDBConfig(cmd, stateDir)`，统一被 `db.go`、`server.go`（`parseServerConfig`）与 `watch.go`（`watchStoreConfig`）调用：支持 `NERV_DB_DRIVER`/`NERV_DB_DSN` 环境变量回退，并在 `driver == "postgres"` 且 `--dsn` 为空时返回 `ExitUsageOrValidationError (2)`；
   - 更新 `internal/cli/step2_e2e_test.go`（L1112–1114）中原把 `--db-driver=postgres` 当作未知驱动的 3 处旧断言为 `--db-driver=unknown-db`；
3. **双层验证体系（零外部依赖 Tier-1 契约单测 + `//go:build integration` 真实 Postgres `storetest` 全量验收）**：
   - 默认 `go test ./...`（Tier-1）：基于可注入 `*sql.DB` 假驱动桩验证全部 SQL 占位符（零 `?`）、`RequireUpToDate` Fail-Closed、事务回滚、领域哨兵错误（`ErrUnitNotFound`/`ErrInvalidArgument`）与 CLI 双驱动配置；
   - `//go:build integration`（`conformance_integration_test.go`）：读取 `NERV_TEST_POSTGRES_DSN`（未设置则 `t.Skip`），运行 `migrate.Migrate` + 完整 `storetest.RunStoreConformance`。

- **绝对禁止事项**：
  - **严禁**引入任何 CGo PostgreSQL 驱动（必须使用纯 Go `github.com/jackc/pgx/v5/stdlib`）；
  - **严禁**在 `Open(ctx, dsn)` 默认生产路径绕过 `migrate.RequireUpToDate` 静默建表；
  - **严禁**在默认 `go test ./...` 中强依赖本机运行真实 PostgreSQL 实例。

---

## 2. 精确文件清单（共 12 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Modify | `go.mod` | — | 新增纯 Go `github.com/jackc/pgx/v5` 依赖 |
| Modify | `go.sum` | — | 锁定 `pgx/v5` 依赖校验和 |
| Create | `internal/store/postgres/store.go` | `postgres` | 连接池/迁移门禁（`Open`/`OpenWithOptions`/`OpenDB`）+ `Cursor`/`Unit`/`Reminder`/`ListActors` 实现 |
| Create | `internal/store/postgres/state.go` | `postgres` | `StateManager`（`Get`/`Set`/`Remove`/`Contains`/`Save`/`Flush` 事务化批量落盘与 `BYTEA` 编解码） |
| Create | `internal/store/postgres/dirs.go` | `postgres` | `UpsertDirectory`/`GetDirectory`/`ListDirectories` 与 `UpsertGrant`/`DeleteGrant`/`ListGrants` 实现 |
| Create | `internal/store/postgres/store_test.go` | `postgres_test` | Tier-1 假驱动契约单测（`$1..$N`、`RequireUpToDate`、`ArchiveUnit` 与 5 探针对抗矩阵） |
| Create | `internal/store/postgres/conformance_integration_test.go` | `postgres_test` | `//go:build integration` 真实 Postgres `migrate.Migrate` + 全量 `storetest.RunStoreConformance` |
| Modify | `internal/cli/root.go` | `cli` | `DefaultStoreRegistry()` 注册 `"postgres"` 驱动（显式防 typed-nil） |
| Modify | `internal/cli/db.go` | `cli` | `DefaultDBOpeners()` 注册 `"postgres"` 并抽出共享 `resolveDBConfig(cmd, stateDir)` |
| Modify | `internal/cli/server.go` | `cli` | `parseServerConfig` 改调 `resolveDBConfig` 支持 `NERV_DB_DRIVER`/`NERV_DB_DSN` 与空 DSN 拒收 |
| Modify | `internal/cli/watch.go` | `cli` | `watchStoreConfig` 改调 `resolveDBConfig` 支持 `NERV_DB_DRIVER`/`NERV_DB_DSN` 与空 DSN 拒收 |
| Modify | `internal/cli/step2_e2e_test.go` | `cli_test` | 将 L1112–1114 原未知驱动负例 `--db-driver=postgres` 更新为 `--db-driver=unknown-db` |

---

## 3. 保姆级实现细则

### 3.1 `internal/store/postgres/{store.go,state.go,dirs.go}`（严格对齐 `store.Store` 19 方法与 `storetest` 不变量）

- 构造与打开签名：
  ```go
  type OpenOptions struct {
      AutoMigrate     bool          // 默认 false（严格要求先运行 nerv db migrate）
      MaxOpenConns    int           // 默认 16
      MaxIdleConns    int           // 默认 4
      ConnMaxLifetime time.Duration // 默认 30m
  }

  func Open(ctx context.Context, dsn string) (*Store, error) // 等价 OpenWithOptions(ctx, dsn, OpenOptions{})
  func OpenWithOptions(ctx context.Context, dsn string, opts OpenOptions) (*Store, error)
  func OpenDB(ctx context.Context, db *sql.DB, opts OpenOptions) (*Store, error) // 便于 Tier-1 注入桩 *sql.DB
  ```
- **迁移门禁行为**：
  - `opts.AutoMigrate == false`：调用 `migrate.RequireUpToDate(ctx, db, migrate.DialectPostgres)`；若返回 `migrate.ErrSchemaNotInitialized` 或 `migrate.ErrSchemaVersionBehind`，包装原始哨兵错误并附提示 `"run: nerv db migrate --db-driver postgres --dsn <dsn>"`（绝不把原始含密码 DSN 拼进报错！）；
  - `opts.AutoMigrate == true`：调用 `migrate.Migrate(ctx, db, migrate.DialectPostgres)`；
- **关键 `storetest` 语义对齐（零偏差）**：
  - **`created_at` 冲突保留**：`UpsertUnit`（`managed_units`）、`UpsertDirectory`（`nerv_directories`）与 `UpsertGrant`（`nerv_directory_grants`）的 `ON CONFLICT ... DO UPDATE` **严禁覆写 `created_at`**（`UpsertGrant` 仅更新 `role`）；
  - **路径规范化**：`UpsertDirectory`/`GetDirectory`/`UpsertGrant`/`DeleteGrant`/`ListGrants`/`UpsertUnit` 查询前一律调用 `store.NormalizeDirPath`；
  - **不透明游标 `BYTEA`**：`SaveCursor` 传 `[]byte(cursor)`，`LoadCursor` 扫 `[]byte` 转 `string`，无损保留 `\x00` 与任意字节；
  - **哨兵错误对齐**：`ArchiveUnit` 在 `RowsAffected == 0` 时返回 `store.ErrUnitNotFound`，已为 `UnitStatusArchived` 时幂等返回 `nil`；`GetDirectory`/`GetUnit`/`LoadCursor` 遇 `sql.ErrNoRows` 返回 `(zero, false, nil)`；非法空参数前置返回 `store.ErrInvalidArgument`；
  - **`StateManager`（`state.go`）**：完整实现 `Get`/`Set`/`Remove`/`Contains`/`Save`/`Flush`；`Save()` 在单个 `BeginTx` 事务内对变更键执行 `INSERT ... ON CONFLICT (actor_type, actor_id, state_key) DO UPDATE SET value_json = EXCLUDED.value_json, updated_at = EXCLUDED.updated_at`，对删除键执行 `DELETE`，失败自动 `Rollback()`；
  - `var _ store.Store = (*Store)(nil)` 编译期接口断言。

### 3.2 `internal/cli/{root.go,db.go,server.go,watch.go}`（防 typed-nil 与共享配置解析）

- `DefaultStoreRegistry()` 中显式防 typed-nil 注册：
  ```go
  if err := reg.Register("postgres", func(ctx context.Context, dsn string) (store.Store, error) {
      st, err := pgstore.Open(ctx, dsn)
      if err != nil {
          return nil, err
      }
      return st, nil
  }); err != nil { ... }
  ```
- `internal/cli/db.go` 抽出 `resolveDBConfig(cmd *cobra.Command, stateDir string) (driver, dsn string, err error)`：
  - 当 `!cmd.Flags().Changed("db-driver")` 且 `os.Getenv("NERV_DB_DRIVER") != ""` 时采用环境变量；
  - 当 `!cmd.Flags().Changed("dsn")` 且 `os.Getenv("NERV_DB_DSN") != ""` 时采用环境变量；
  - `driver == "sqlite"` 且 `dsn == ""` 默认 `filepath.Join(stateDir, "nerv.db")`；
  - `driver == "postgres"` 且 `strings.TrimSpace(dsn) == ""` 返回 `ExitError{Code: ExitUsageOrValidationError, Err: ...}`；
  - `db.go`、`server.go`（`parseServerConfig`）与 `watch.go`（`watchStoreConfig`）三处统一复用 `resolveDBConfig`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，默认零外部 Postgres 依赖）

1. **`internal/store/postgres/store_test.go`（含 `TestPostgresStore_Adversarial`，Probe 1–4）**：
   - **Probe 1（未初始化与低版本启动 Fail-Closed 守卫）**：通过自定义 `database/sql/driver` 桩注入 `OpenDB` 分别模拟 `to_regclass == NULL`（未初始化）与 `version == 1 < target`（低版本），断言 `OpenDB(..., OpenOptions{AutoMigrate: false})` 分别返回 `errors.Is(err, migrate.ErrSchemaNotInitialized)` 与 `errors.Is(err, migrate.ErrSchemaVersionBehind)`，错误文本提示 `nerv db migrate` 且零密码泄露；
   - **Probe 2（全 19 方法 `$1..$N` 占位符、`created_at` 保留与 `\x00` `BYTEA` 游标）**：通过记录型 `database/sql/driver` 桩驱动 `StateManager`（`Get`/`Set`/`Remove`/`Contains`/`Save`/`Flush`）、`LoadCursor`/`SaveCursor`（含 `\x00` 字节）、`UpsertUnit`/`GetUnit`/`ListUnits`/`ArchiveUnit`、`UpsertReminder`/`DeleteReminder`/`ListDueReminders` 与 `UpsertDirectory`/`GetDirectory`/`ListDirectories`/`UpsertGrant`/`DeleteGrant`/`ListGrants`，断言所有 SQL 仅用 `$1..$N`（零 `?`、零 `INSERT OR IGNORE`）、`ON CONFLICT` 不覆写 `created_at` 且 `StateManager.Save` 失败触发 `Rollback`；
   - **Probe 3（真实领域哨兵错误与 `ctx.Canceled` 传播）**：模拟 `ArchiveUnit` 0 行影响断言返回 `store.ErrUnitNotFound`；验证空 `dsn`/空 `actorType`/空 `unitID` 前置返回 `store.ErrInvalidArgument`（0 次 SQL 调用）；验证已取消 `ctx` 返回 `context.Canceled`；
   - **Probe 4（全 CLI 双驱动注册、`NERV_DB_DRIVER`/`NERV_DB_DSN` 与空 DSN 拒收 + `step2_e2e_test.go` 全绿）**：断言 `DefaultStoreRegistry()` 与 `DefaultDBOpeners()` 均已注册 `"sqlite"` 与 `"postgres"`；分别测试 `nerv server`、`nerv watch list`、`nerv db status` 在 `NERV_DB_DRIVER=postgres` 缺 `--dsn` 时返回退出码 `2`；
2. **`internal/store/postgres/conformance_integration_test.go` + 全局门禁（Probe 5）**：
   - **Probe 5（`//go:build integration` 真实 Postgres `storetest` 编通 + 零 CGo/零 `nib` 全局门禁收口）**：确认 `-tags=integration` 编译零错（有 `NERV_TEST_POSTGRES_DSN` 时跑完 `migrate.Migrate` + 全量 `storetest.RunStoreConformance`）；验证主仓零 CGo、零 `nib` 泄露，执行 `go run ./scripts/check-go-quality.go` 全绿通过（`< 30s`）。
