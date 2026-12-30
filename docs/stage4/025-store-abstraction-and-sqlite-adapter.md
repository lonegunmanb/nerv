# 分片 025：`internal/store` 数据库无关存储抽象、一致性套件与 SQLite 适配扩展

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../stage1/003-actorspec-and-actorrt-memharness.md](../stage1/003-actorspec-and-actorrt-memharness.md) 与 [../stage1/005-local-sqlite-and-cas-blobstore.md](../stage1/005-local-sqlite-and-cas-blobstore.md)。
> **前置依赖**：Stage 1（`003` `internal/actorrt`、`005` `internal/runtime/local`）。
> **工作量预算**：`C=4, B=3, L=0 (414 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片建立 `nerv` **数据库无关（Database-Agnostic）的持久化抽象层 `internal/store`**，使上层运行时（`Engine`、`WatchManager`、`LocalCollectorHost`、未来 Step 4 WebUI）100% 与 SQLite 解耦，未来可直接接入 PostgreSQL 驱动而无需修改任何业务逻辑：

1. **冻结存储接口与零全局态驱动注册表（`internal/store/store.go`）**：仅导入 Go 标准库与 `internal/actorrt`（零 `database/sql`/SQLite/Postgres/`testing`/第三方驱动依赖！），定义四大正交子接口 `StateStore`（含 `ListActors`）、`CursorStore`、`UnitStore`、`ReminderStore`，聚合为 `Store` 接口，并提供零全局状态 `Registry`（`NewRegistry`/`Register`/`Open` 供 `032` `--db-driver` 消费）；所有持久化时间戳统一为 **UTC 微秒精度**（`t.UTC().Truncate(time.Microsecond)`），确保 `MemStore`、`SQLiteStore` 与未来 PostgreSQL `TIMESTAMPTZ`（1 µs 精度）100% 无损一致。
2. **后端无关一致性测试套件（`internal/store/storetest/conformance.go`）与内存参考实现（`internal/store/mem_store.go`）**：将依赖 `"testing"` 的 `RunStoreConformance(t *testing.T, openFn OpenStoreFunc)` 严格隔离在独立子包 `internal/store/storetest` 中（绝不污染生产二进制 `cmd/nerv`），并提供共享已提交存储的纯内存 `MemStore`。
3. **无侵入扩展 Stage 1 `SQLiteStore`（`sqlite_store.go` + `sqlite_store_ext.go`）**：在 `OpenSQLiteStore` 建表流程追加 `managed_units` / `actor_reminders` 两张表、将既有空白参数错误包装为 `store.ErrInvalidArgument`（100% 兼容 `005`），并补齐 `store.Store` 全部方法直接通过 `storetest.RunStoreConformance`（含关闭重开冷重启持久性）。

- **绝对禁止事项**：
  - **严禁**在 `internal/store/`（不含 `storetest/` 与 `*_test.go`）中导入 `testing`、`database/sql`、`modernc.org/sqlite`、`pgx` 或任何数据库驱动包；
  - **严禁**破坏 `005` 既有 `SQLiteStore` 导出签名与 `actor_state`/`collector_cursors` 表结构；
  - **严禁**在持锁期间调用任何接受 `ctx` 的方法（遵守 `tmgocheck` `no_ctx_call_under_lock`）或遗漏 `rows.Close()`/`rows.Err()` 检查。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/store/store.go` | `store` | `UnitStatus`、`UnitRecord`、`ReminderRecord`、`StateStore`/`CursorStore`/`UnitStore`/`ReminderStore`/`Store`、`Opener`/`Registry` 与哨兵错误 |
| Create | `internal/store/mem_store.go` | `store` | 纯内存线程安全 `MemStore` 与共享已提交态的 `memStateManager`（深拷贝隔离） |
| Create | `internal/store/storetest/conformance.go` | `storetest` | 导出 `OpenStoreFunc` 与 `RunStoreConformance(t *testing.T, openFn OpenStoreFunc)`（独立子包隔离 `testing`） |
| Create | `internal/store/store_test.go` | `store_test` | 对 `MemStore` 运行 `storetest.RunStoreConformance`、`Registry` 单测及 5 探针对抗矩阵 `TestMemStore_Adversarial` |
| Modify | `internal/runtime/local/sqlite_store.go` | `local` | 在 `initializeSQLite` 追加扩展表 DDL，并将 `LoadCursor`/`SaveCursor`/`StateManager` 空白参数错误包装为 `store.ErrInvalidArgument`（100% 兼容 `005`） |
| Create | `internal/runtime/local/sqlite_store_ext.go` | `local` | 为 `005` `SQLiteStore` 补齐 `managed_units`/`actor_reminders` DDL、`ListActors`、`UnitStore`、`ReminderStore` 与 `Driver()` |
| Create | `internal/runtime/local/sqlite_conformance_test.go` | `local_test` | 对 `SQLiteStore`（真实文件库 + 冷重启）运行 `storetest.RunStoreConformance` 与 5 探针对抗矩阵 |

---

## 3. 保姆级实现细则

### 3.1 `internal/store/store.go`（零驱动/零 `testing` 依赖冻结契约）

```go
var (
	ErrInvalidArgument = errors.New("store: invalid argument")
	ErrUnitNotFound    = errors.New("store: unit not found")
	ErrDriverNotFound  = errors.New("store: driver not found")
)

type UnitStatus string
const (
	UnitStatusActive   UnitStatus = "ACTIVE"
	UnitStatusArchived UnitStatus = "ARCHIVED"
)

type UnitRecord struct {
	UnitID       string     `json:"unit_id"`
	PlanRevision string     `json:"plan_revision"`
	SourcePath   string     `json:"source_path"`
	Status       UnitStatus `json:"status"`
	RetireReason string     `json:"retire_reason,omitempty"`
	AuthzEpoch   uint64     `json:"authz_epoch"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	ArchivedAt   *time.Time `json:"archived_at,omitempty"`
}

type ReminderRecord struct {
	ActorType string    `json:"actor_type"`
	ActorID   string    `json:"actor_id"`
	Name      string    `json:"name"`
	DueAt     time.Time `json:"due_at"`
	TickGen   uint64    `json:"tick_gen"` // 透传 TimeoutActor 代数围栏（非 Timeout 提醒为 0）
	UpdatedAt time.Time `json:"updated_at"`
}

type StateStore interface {
	StateManager(actorType, actorID string) (actorrt.StateManager, error)
	ListActors(ctx context.Context, actorType string) ([]string, error) // 返回字典序去重非 nil actor_id 列表
}

type CursorStore interface {
	LoadCursor(ctx context.Context, collectorID string) (string, bool, error)
	SaveCursor(ctx context.Context, collectorID, cursor string) error
}

type UnitStore interface {
	UpsertUnit(ctx context.Context, rec UnitRecord) error
	GetUnit(ctx context.Context, unitID string) (UnitRecord, bool, error)
	ListUnits(ctx context.Context) ([]UnitRecord, error) // 按 UnitID 字典序返回非 nil 切片
	ArchiveUnit(ctx context.Context, unitID, reason string, archivedAt time.Time) error
}

type ReminderStore interface {
	UpsertReminder(ctx context.Context, rec ReminderRecord) error
	DeleteReminder(ctx context.Context, actorType, actorID, name string) error
	ListDueReminders(ctx context.Context, now time.Time) ([]ReminderRecord, error) // 返回 DueAt <= now，按 (DueAt, ActorType, ActorID, Name) 排序的非 nil 切片
}

type Store interface {
	StateStore
	CursorStore
	UnitStore
	ReminderStore
	Driver() string // "sqlite" | "postgres" | "memory"
	Close() error
}

type Opener func(ctx context.Context, dsn string) (Store, error)

type Registry struct { /* mu sync.RWMutex; openers map[string]Opener */ }
func NewRegistry() *Registry
func (r *Registry) Register(driver string, opener Opener) error // 拒绝空白 driver 或 nil opener
func (r *Registry) Open(ctx context.Context, driver, dsn string) (Store, error) // 未注册返回 ErrDriverNotFound
```
- **冻结校验与时间/边界语义**（`MemStore`、`SQLiteStore` 与未来 `PostgresStore` 100% 一致）：
  - **UTC 微秒归一化**：所有持久化时间在写入与读取时统一执行 `t.UTC().Truncate(time.Microsecond)`（兼容 PostgreSQL `TIMESTAMPTZ` 1 µs 精度且无 2262 年溢出风险）；
  - **`UnitRecord.Validate()`**：`UnitID`/`PlanRevision` 非空白；`Status` 仅限 `ACTIVE`/`ARCHIVED`；`AuthzEpoch > 0 && AuthzEpoch <= math.MaxInt64`（防 SQL `INTEGER`/`BIGINT` 溢出）；`!CreatedAt.IsZero() && !UpdatedAt.IsZero()`；**`Status == ARCHIVED` 时必须 `ArchivedAt != nil && !ArchivedAt.IsZero()`，`Status == ACTIVE` 时必须 `ArchivedAt == nil`**；任一违例返回 `ErrInvalidArgument`；
  - **`UpsertUnit`**：冲突时**保留原有 `CreatedAt`**，覆盖可变字段（`PlanRevision`/`SourcePath`/`Status`/`RetireReason`/`AuthzEpoch`/`UpdatedAt`/`ArchivedAt`）；
  - **`ArchiveUnit(ctx, unitID, reason, archivedAt)`**：校验 `unitID` 非空白且 `!archivedAt.IsZero()`（否则返回 `ErrInvalidArgument`）；若 `unitID` 不存在返回 `ErrUnitNotFound`；**若该单元已处于 `ARCHIVED`，执行幂等无操作（保留首次 `RetireReason`/`ArchivedAt` 与 `AuthzEpoch` 并返回 `nil`）**；若处于 `ACTIVE`，置 `Status = ARCHIVED`、`RetireReason = reason`、`ArchivedAt = &normTime`、`UpdatedAt = normTime` 且**保持 `AuthzEpoch` 不变**；
  - **`ReminderRecord.Validate()`**：`ActorType`/`ActorID`/`Name` 非空白、`TickGen <= math.MaxInt64`、`!DueAt.IsZero() && !UpdatedAt.IsZero()`（零隐式 `time.Now()`）；`ListDueReminders` 拒绝 `now.IsZero()` 返回 `ErrInvalidArgument`。

### 3.2 `internal/store/mem_store.go`（共享已提交态的纯内存实现）

- `MemStore` 内部以 `mu sync.Mutex` 保护已提交状态表 `committed map[actorKey]map[string][]byte`、`cursors`、`units`、`reminders`（所有方法入口先检查 `ctx.Err()` **再加锁**，遵守 `no_ctx_call_under_lock`）；
- `StateManager(actorType, actorID)` 返回绑定同一底层 `MemStore` 的 `memStateManager`（绝不直接套壳不暴露 `committed` 的 `actorrt.MemStateManager`）：
  1. 同一 `(actorType, actorID)` 多次调用 `StateManager` 共享底层已提交状态（与 SQLite/Postgres 行为 100% 一致）；
  2. 独立维护 staged 缓冲，支持读己之写、`Save` 原子提交、`Flush` 回滚，空白 `key` 或 `out == nil` 返回 `ErrInvalidArgument`；
  3. **`ListActors(ctx, actorType)` 仅反映已提交状态**：未 `Save` 的暂存写不可见；当某 Actor 最后一个键被 `Remove` + `Save` 清空后，自动删除该 `actorKey` 条目，使其立即从 `ListActors` 中消失；
- 所有返回的结构体（含 `UnitRecord.ArchivedAt` 指针）与切片均返回深拷贝，防外部别名篡改。

### 3.3 `internal/runtime/local/sqlite_store_ext.go` 与 `sqlite_store.go`

- 编译期契约断言：`var _ store.Store = (*SQLiteStore)(nil)`；
- 在 `sqlite_store.go` `initializeSQLite` 追加 `managed_units` 与 `actor_reminders` 建表 DDL（时间字段用 `UnixMicro()` 存 UTC 微秒整数，未来迁 PostgreSQL 仅换 `$1..$N` 与 `TIMESTAMPTZ`），并将 `LoadCursor`/`SaveCursor`/`StateManager` 的空白参数错包装 `fmt.Errorf("%w: ...", store.ErrInvalidArgument)`：
  ```sql
  CREATE TABLE IF NOT EXISTS managed_units (
      unit_id       TEXT PRIMARY KEY,
      plan_revision TEXT NOT NULL,
      source_path   TEXT NOT NULL,
      status        TEXT NOT NULL,
      retire_reason TEXT NOT NULL DEFAULT '',
      authz_epoch   INTEGER NOT NULL,
      created_at    INTEGER NOT NULL,
      updated_at    INTEGER NOT NULL,
      archived_at   INTEGER
  );
  CREATE TABLE IF NOT EXISTS actor_reminders (
      actor_type TEXT NOT NULL,
      actor_id   TEXT NOT NULL,
      name       TEXT NOT NULL,
      due_at     INTEGER NOT NULL,
      tick_gen   INTEGER NOT NULL DEFAULT 0,
      updated_at INTEGER NOT NULL,
      PRIMARY KEY (actor_type, actor_id, name)
  );
  CREATE INDEX IF NOT EXISTS idx_actor_reminders_due ON actor_reminders (due_at);
  ```
- `ListActors(ctx, actorType)`：校验 `actorType` 非空白，查 `SELECT DISTINCT actor_id FROM actor_state WHERE actor_type = ? ORDER BY actor_id ASC`（检查 `rows.Close()`/`rows.Err()`，返回非 `nil` 切片）；
- `UpsertUnit`：`INSERT INTO managed_units ... ON CONFLICT(unit_id) DO UPDATE SET plan_revision=excluded.plan_revision, source_path=excluded.source_path, status=excluded.status, retire_reason=excluded.retire_reason, authz_epoch=excluded.authz_epoch, updated_at=excluded.updated_at, archived_at=excluded.archived_at`（保留原 `created_at`！）；
- `ArchiveUnit`：先在单事务内查当前 `status`——不存在返回 `store.ErrUnitNotFound`，已为 `ARCHIVED` 直接提交返回 `nil`（保留首次原因与时间），否则更新为 `ARCHIVED`（保持 `authz_epoch` 不变）；
- `ListDueReminders(ctx, now)`：校验 `!now.IsZero()`，查 `due_at <= ?` 按 `due_at ASC, actor_type ASC, actor_id ASC, name ASC` 排序返回非 `nil` 切片；`Driver()` 返回 `"sqlite"`。

### 3.4 `internal/store/storetest/conformance.go`

- 唯一冻结签名：
  ```go
  type OpenStoreFunc func(t *testing.T) (s store.Store, reopen func(t *testing.T) store.Store)
  func RunStoreConformance(t *testing.T, openFn OpenStoreFunc)
  ```
  （`reopen` 负责先关闭前句柄再重开，最终句柄经 `t.Cleanup` 关闭确保 Windows `t.TempDir()` 零文件锁残留；纯内存后端传 `reopen == nil` 跳过冷重启子用例）；
- 覆盖 6 组标准化子测试：`StateAndListActors`、`CursorRoundTrip`、`UnitLifecycle`（含 `UpsertUnit` 保 `CreatedAt`、重复 `ArchiveUnit` 幂等保首次记录、`ErrUnitNotFound`）、`ReminderUpsertAndDueOrder`（含同微秒多提醒确定性排序）、`ColdRestartPersistence`（UTC 微秒无损往返）与 `ContextCancellationAndValidation`（含 `AuthzEpoch`/`TickGen > math.MaxInt64` 与空白参数返回 `ErrInvalidArgument`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/store/store_test.go`（含 `TestMemStore_Adversarial`，顶部映射 Probe 1–5）**：
   - 执行 `storetest.RunStoreConformance(t, ...)` 并测试 `Registry.Register`/`Open`/`ErrDriverNotFound`；
   - Probe 1（同级方法干扰）：未 `Save` 的 `Set` 不可见于 `ListActors`，`Remove`+`Save` 末键后立即消失；`UpsertUnit` 保留 `CreatedAt`；重复 `ArchiveUnit` 幂等保留首次 `RetireReason`/`ArchivedAt`；
   - Probe 2（键隔离）：同 `actorID` 跨 `actorType`、同提醒 `Name` 跨 `(actorType, actorID)` 严格隔离；
   - Probe 4（故障/别名隔离）：外部修改返回的 `UnitRecord.ArchivedAt` 或切片不污染内部状态；非法记录或已取消 `ctx` 写入零污染。
2. **`internal/runtime/local/sqlite_conformance_test.go`（含 `TestSQLiteStoreConformance_Adversarial`）**：
   - Probe 3 & 5（真实文件库 + 冷重启边界）：基于 `t.TempDir()` 真实 SQLite 文件与真实 `Close`/`OpenSQLiteStore` `reopen` 跑通全量 `storetest.RunStoreConformance`，验证同微秒多提醒排序与 UTC 微秒冷重启无损往返；
   - 依赖红线验证：通过 `go/parser` 或 `go list` 单测断言 `internal/store` 非测试源码零导入 `testing`/`database/sql`/`modernc.org/sqlite`/`nib`。
3. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认 `rowserrcheck`/`sqlclosecheck`/`no_ctx_call_under_lock`/`deadcode` 与全部单测 `< 30s` 全绿通过。
