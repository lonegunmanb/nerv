# 分片 067：多方言版本化 DB Migration 引擎与 `nerv db migrate` 一次性子命令

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../../internal/runtime/local/sqlite_store.go](../../internal/runtime/local/sqlite_store.go)、[../../internal/runtime/local/sqlite_store_ext.go](../../internal/runtime/local/sqlite_store_ext.go)、[../../internal/cli/root.go](../../internal/cli/root.go) 与 [../../internal/cli/server.go](../../internal/cli/server.go)。
> **前置依赖**：Stage 4（`025` `internal/store`）、Stage 6（`038` `nerv_directories`/`nerv_directory_grants` 扩展表）。
> **工作量预算**：`C=4, B=3, L=1 (sqlite_store.go + sqlite_store_ext.go 839 LOC), S=4, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片建立 **`nerv` 统一数据库版本化迁移底座（`internal/store/migrate`）** 与 **启动前一次性运维子命令（`nerv db migrate` / `nerv db status`）**，同时支持 `sqlite` 与 `postgres` 两套 SQL 方言，实现“未初始化自动建库、低版本按序事务升级、高版本与校验和漂移 Fail-Closed 阻断”，为 `068`（纯 Go PostgreSQL 适配器）与 K8s `initContainer` / systemd 启动前一次性迁移铺平道路：

1. **多方言版本化迁移引擎（`internal/store/migrate/`）**：
   - 使用 `embed.FS` 内嵌按版本号严格递增命名的 SQL 脚本：`sql/sqlite/{0001_initial.sql,0002_indexes.sql}` 与 `sql/postgres/{0001_initial.sql,0002_indexes.sql}`（1:1 覆盖全部 6 张核心表 + `idx_actor_reminders_due` + 根 `/` 种子数据及 `v2` 复合索引）；
   - 在目标库维护版本元数据表 **`nerv_schema_migrations(version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at BIGINT NOT NULL)`**（`applied_at` 统一存储 UTC Unix 微秒 `time.Now().UTC().UnixMicro()`）；
   - **四态确定性判定**：
     - **未初始化**（`Status` 经 `sqlite_master` / `to_regclass('public.nerv_schema_migrations')` 只读检测无版本表，零写副作用）：创建元数据表并按 `v1 -> ... -> latest` 事务化建库（兼容既有已建 `managed_units` 但无版本表的存量 SQLite 旧库，通过大小写不敏感 `PRAGMA table_info(managed_units)` 幂等补齐缺失列并基线化，完整保留既有一致性迁移单测！）；
     - **版本偏低**（`current < target`）：仅按升序逐版本执行待升级 SQL（SQLite 用事务锁，PostgreSQL 用同连接 `pg_advisory_lock` + 事务防多副本并发竞态）；
     - **已是最新**（`current == target`）：幂等空操作返回 `AppliedCount == 0`；
     - **异常 Fail-Closed**：`current > target` 返回 `ErrSchemaVersionAhead`；已应用版本脚本 SHA-256 校验和不匹配返回 `ErrMigrationChecksumMismatch`；
2. **一次性启动子命令（`internal/cli/db.go` + `root.go`）**：
   - **严格对齐既有 `server`/`watch` 参数规范**：`--state-dir`（默认 `.nerv`）、`--db-driver`（默认 `sqlite`，回退 `NERV_DB_DRIVER`）、`--dsn`（回退 `NERV_DB_DSN`，`sqlite` 缺省路径严格为 `filepath.Join(stateDir, "nerv.db")` 即 `.nerv/nerv.db`）、`--json`；
   - **`nerv db migrate`**：执行一次性检测→初始化/升级任务，成功退出 `ExitOK (0)`，版本超前/校验和漂移/连接失败退出非零；
   - **`nerv db status`**：只读输出 `initialized`、`current_version`、`target_version`、`pending_count` 与已应用列表；
   - 在 `cli.Options` 冻结可插拔 `DBOpeners map[string]SQLDBOpener` 与 `DefaultDBOpeners()`（本片内置 `"sqlite"`，`068` 一行注册 `"postgres"`）；
3. **彻底收口 `SQLiteStore` 建表路径（`internal/runtime/local/{sqlite_store.go,sqlite_store_ext.go}`）**：
   - 移除 `sqlite_store_ext.go` 中的 `init()`、`nerv_migrate_managed_units` 标量函数黑科技与重复 DDL 常量（保持 `sqlitePragmas` 仅含 4 条纯 `PRAGMA` 语句），由 `OpenSQLiteStore` 统一委托 `migrate.Migrate(ctx, db, migrate.DialectSQLite)`！

- **绝对禁止事项**：
  - **严禁**引入 CGo 或在本分片引入 `pgx`（`pgx/v5/stdlib` 留给 `068`）；
  - **严禁** `Status()` 对未初始化空库产生任何写副作用（不得顺手建表或在 Postgres 事务内靠报错探测表存在）；
  - **严禁**在 `nerv db migrate` 错误输出或 `--json` 输出中泄露带密码的 DSN 明文（必须脱敏为 `***`）。

---

## 2. 精确文件清单（共 11 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `internal/store/migrate/migrate.go` | `migrate` | `Dialect`、`Migration`、`StatusReport`、`MigrateResult`、`Status`/`Migrate`/`RequireUpToDate` 核心引擎 |
| Create | `internal/store/migrate/sql/sqlite/0001_initial.sql` | — | SQLite 初始 6 张表 + `idx_actor_reminders_due` + 根 `/` 种子数据 |
| Create | `internal/store/migrate/sql/sqlite/0002_indexes.sql` | — | SQLite `idx_managed_units_dir_status` 与 `idx_actor_state_type_actor` 升级脚本 |
| Create | `internal/store/migrate/sql/postgres/0001_initial.sql` | — | PostgreSQL 初始 6 张表（全 64 位 `BIGINT`/`BYTEA`/`BOOLEAN`）+ `idx_actor_reminders_due` + 根 `/` 种子 |
| Create | `internal/store/migrate/sql/postgres/0002_indexes.sql` | — | PostgreSQL 对应索引升级脚本（与 SQLite 版本号 1:1 严格对齐） |
| Create | `internal/store/migrate/migrate_test.go` | `migrate_test` | SQLite 实库初始化/升级/旧库兼容/高版本与校验和拒收 + Postgres 协议桩对抗测试（Probe 1–4） |
| Modify | `internal/runtime/local/sqlite_store.go` | `local` | `initializeSQLite` 仅跑 4 条 `PRAGMA` 后委托 `migrate.Migrate(ctx, db, migrate.DialectSQLite)` |
| Modify | `internal/runtime/local/sqlite_store_ext.go` | `local` | 移除 `init()`、重复 DDL 常量与 `nerv_migrate_managed_units` 标量函数迁移黑科技 |
| Create | `internal/cli/db.go` | `cli` | `SQLDBOpener`/`DefaultDBOpeners`、`RedactDSN` 与 `nerv db migrate`/`nerv db status` 子命令 |
| Modify | `internal/cli/root.go` | `cli` | `Options` 增量增加 `DBOpeners map[string]SQLDBOpener`，`NewRootCmd` 注册 `newDBCmd(opts)` |
| Create | `internal/cli/db_test.go` | `cli` | `nerv db migrate`/`status` 一次性闭环与 DSN 密码脱敏测试（Probe 5） |

---

## 3. 保姆级实现细则

### 3.1 `internal/store/migrate/migrate.go` 与双端 Schema 冻结契约

- **冻结 `0001_initial.sql` 6 表 + 索引双端类型映射（防 Postgres 32 位 `INTEGER` 溢出 `UnixMicro()`/`math.MaxInt64`！）**：
  | 表名 | 关键列与 SQLite → PostgreSQL 精确类型映射 |
  | :--- | :--- |
  | `actor_state` | `(actor_type TEXT, actor_id TEXT, state_key TEXT)` PK；`value_json`: `BLOB` → **`BYTEA`**；`updated_at`: `INTEGER` → **`BIGINT`** |
  | `collector_cursors` | `collector_id TEXT` PK、`cursor_value`: `TEXT` → **`BYTEA`**（PostgreSQL `TEXT` 拒收 `\x00` 字节，用 `BYTEA` 无损透传不透明游标）、`updated_at`: `INTEGER` → **`BIGINT`** |
  | `managed_units` | `unit_id TEXT` PK、`plan_revision`/`source_path`/`status`/`retire_reason`（默认 `''`）/`dir_path`（默认 `'/'`）/`visibility`（默认 `''`）`TEXT`；`authz_epoch`/`created_at`/`updated_at`/`archived_at`（可空）: `INTEGER` → **`BIGINT`** |
  | `actor_reminders` | `(actor_type, actor_id, name)` PK；`due_at`/`tick_gen`（默认 `0`）/`updated_at`: `INTEGER` → **`BIGINT`**；含 `idx_actor_reminders_due ON actor_reminders (due_at)` |
  | `nerv_directories` | `path TEXT` PK、`visibility TEXT`、`vault_fence`: `INTEGER DEFAULT 0` → **`BOOLEAN DEFAULT FALSE`**、`created_at`/`updated_at`/`archived_at`: `INTEGER` → **`BIGINT`**；根 `/` 种子：SQLite `INSERT OR IGNORE ... CAST(unixepoch('now','subsec')*1000000 AS INTEGER)` vs Postgres `INSERT INTO ... VALUES ('/','internal',FALSE,CAST(EXTRACT(EPOCH FROM NOW())*1000000 AS BIGINT),...) ON CONFLICT (path) DO NOTHING` |
  | `nerv_directory_grants` | `(dir_path, principal_type, principal_id)` PK、`role TEXT`、`created_at`: `INTEGER` → **`BIGINT`** |
- **`0002_indexes.sql`（双端一致）**：
  - `CREATE INDEX IF NOT EXISTS idx_managed_units_dir_status ON managed_units (dir_path, status);`
  - `CREATE INDEX IF NOT EXISTS idx_actor_state_type_actor ON actor_state (actor_type, actor_id);`
- **API 与锁协议**：
  ```go
  type Dialect string
  const (
      DialectSQLite   Dialect = "sqlite"
      DialectPostgres Dialect = "postgres"
  )
  var (
      ErrUnsupportedDialect        = errors.New("migrate: unsupported dialect")
      ErrSchemaNotInitialized      = errors.New("migrate: database schema is not initialized")
      ErrSchemaVersionBehind       = errors.New("migrate: database schema version is behind binary")
      ErrSchemaVersionAhead        = errors.New("migrate: database schema version is ahead of binary")
      ErrMigrationChecksumMismatch = errors.New("migrate: applied migration checksum mismatch")
  )
  func LoadMigrations(dialect Dialect) ([]Migration, error)
  func Status(ctx context.Context, db *sql.DB, dialect Dialect) (StatusReport, error)
  func Migrate(ctx context.Context, db *sql.DB, dialect Dialect) (MigrateResult, error)
  func RequireUpToDate(ctx context.Context, db *sql.DB, dialect Dialect) error
  ```
  - `Status` 零写探测表存在：SQLite 查 `SELECT 1 FROM sqlite_master WHERE type='table' AND name='nerv_schema_migrations'`，Postgres 查 `SELECT to_regclass('public.nerv_schema_migrations') IS NOT NULL`；
  - `Migrate`：Postgres 同连接 `db.Conn(ctx)` 获取 `pg_advisory_lock(7869828601)` 并 `defer pg_advisory_unlock`；SQLite 在未初始化但已存在 `managed_units` 时直接在打开的 `*sql.DB` 上通过大小写不敏感 `PRAGMA table_info(managed_units)`（`strings.ToLower(name)`）补齐缺失 `dir_path`/`visibility` 列，完整兼容 `Stage4Migration` / `Stage4MigrationUppercase` / `MigrationEscapesURIPath` / `RawObservationDoesNotMigrate`；每版本在独立事务内执行 DDL 并以 `time.Now().UTC().UnixMicro()` 写入 `nerv_schema_migrations`。

### 3.2 `internal/cli/db.go` 与 `internal/cli/root.go`（冻结 `SQLDBOpener` 接缝）

```go
type SQLDBOpener func(ctx context.Context, dsn string) (*sql.DB, error)

// Options 增量字段：
DBOpeners map[string]SQLDBOpener // nil 时回退 DefaultDBOpeners()

func DefaultDBOpeners() map[string]SQLDBOpener // 本片内置 "sqlite"（创建父目录 + WAL/busy_timeout）；068 注册 "postgres"
```
- 命令：`nerv db migrate` / `nerv db status`，标志严格对齐 `server`/`watch`：`--state-dir`（默认 `.nerv`）、`--db-driver`（默认 `sqlite`，回退 `NERV_DB_DRIVER`）、`--dsn`（回退 `NERV_DB_DSN`，`sqlite` 缺省 `filepath.Join(stateDir, "nerv.db")`）、`--json`；
- `RedactDSN(raw string) string`：掩码 URL 密码与 KV `password=...` 为 `***`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零外部 Postgres 进程）

1. **`internal/store/migrate/migrate_test.go`（Probe 1–4）**：
   - **Probe 1（空库初始化 + 幂等重复执行 + `Status` 零写副作用）**：对全新 SQLite 文件先调 `Status` 断言 `Initialized == false` 且库内零表生成；调 `Migrate` 断言从 `v0 -> v2` 成功且根目录 `/` 已预置；再次调 `Migrate` 断言 `AppliedCount == 0`；
   - **Probe 2（低版本 `v1 -> v2` 递增升级 + 存量无版本表 SQLite 旧库含大写列名无缝升级）**：仅应用 `v1` 验证 `RequireUpToDate` 返回 `ErrSchemaVersionBehind`，再跑 `Migrate` 仅执行 `v2` 并保留旧数据；构造无版本表且缺 `dir_path`/`visibility` 列（及大写列名）的旧 `managed_units` 表验证升级后数据零丢失且既有 `sqlite_conformance_test.go` 全绿；
   - **Probe 3（高版本 `ErrSchemaVersionAhead` + 校验和漂移 `ErrMigrationChecksumMismatch` Fail-Closed）**：注入 `version = 999` 断言返回 `ErrSchemaVersionAhead`；篡改 `v1` `checksum` 断言返回 `ErrMigrationChecksumMismatch`；
   - **Probe 4（双 SQL 方言 1:1 版本对齐 + `BIGINT` 守卫 + Postgres Advisory Lock 协议桩）**：验证 `DialectSQLite` 与 `DialectPostgres` 版本号/名称完全一致，Postgres SQL 零 SQLite 专有语法且时间戳/epoch 列均为 `BIGINT`；通过自定义 `database/sql/driver` 桩验证 `DialectPostgres` 依次执行 `pg_advisory_lock`、`$1..$4` 参数化插入与 `pg_advisory_unlock`；
2. **`internal/cli/db_test.go`（Probe 5）**：
   - **Probe 5（`nerv db migrate`/`status` CLI 一次性闭环 + 默认 `.nerv/nerv.db` 对齐 + DSN 密码脱敏 + 全局门禁收口）**：通过 `NewRootCmd` 验证 `--state-dir <tmp>` 下 `nerv db status --json`（未初始化）→ `nerv db migrate --json`（建库至 `.nerv/nerv.db`）→ 再次 `nerv db status --json`（`pending_count == 0`）；注入返回错误的假 `"postgres"` `SQLDBOpener` 并传入含明文密码的 `--dsn postgres://nerv:s3cr3t@127.0.0.1:5432/nerv` 断言错误输出已脱敏且零 `s3cr3t` 泄露；执行 `go run ./scripts/check-go-quality.go` 全绿通过。
