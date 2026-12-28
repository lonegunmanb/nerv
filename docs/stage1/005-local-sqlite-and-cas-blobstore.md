# 分片 005：`internal/runtime/local` 纯 Go SQLite 持久化与 `LocalCASBlobStore`

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.0 & §6.3、[002-hookspurity-protocol-and-spi.md](./002-hookspurity-protocol-and-spi.md) 与 [003-actorspec-and-actorrt-memharness.md](./003-actorspec-and-actorrt-memharness.md)。
> **前置依赖**：分片 `002`（`internal/protocol`、`internal/spi`）、`003`（`internal/actorrt`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片交付 `nerv --dev` 零外部依赖单二进制所需的本地持久化底座 `internal/runtime/local`（100% 纯 Go 零 CGo、零 `nib`）：

1. **`SQLiteStore` 与 `SQLiteStateManager`**：基于纯 Go `modernc.org/sqlite` 实现 `actorrt.StateManager`（单事务原子提交 staged 写/删、读己之写语义、带代数 `gen` 保护防并发新写被提交清空、失败保留 staged 直至 `Flush`、跨 Actor 实例严格键隔离）以及采集游标持久化（`LoadCursor`/`SaveCursor`）。
2. **`LocalCASBlobStore`**：实现 `spi.BlobStore` 内容寻址本地存储（`<root>/sha256/<ab>/<64-hex>` + 原子 `.meta.json` sidecar），通过内部读写锁保护纯 `os.*` 文件操作避免 Windows 共享锁冲突，强制 `ValidateDigest` 防路径穿越，并在 `Get` 与 `Stat` 执行 SHA-256 / 长度完整性校验。
3. **Claim-Check 辅助函数**：提供 `OffloadIfNeeded` 与 `ResolvePayload`，按 `spi.ClaimCheckThresholdBytes`（`4096` 字节）透明卸载/回读 `protocol.EventEnvelope` 大载荷，拒绝矛盾双载荷并在回读时强制核验 SHA-256 摘要。

- **绝对禁止事项**：
  - **严禁**引入任何 CGo SQLite 驱动（如 `mattn/go-sqlite3`，必须使用 `modernc.org/sqlite`）；
  - **严禁**在本分片实现 `LocalCollectorHost`、`LocalActionRunner`、HTTP 轮询或任何网络 I/O（留给 Step 2）；
  - **严禁**在持有 `sync.Mutex`/`sync.RWMutex` 期间调用任何接受 `ctx` 的方法（遵守 `tmgocheck` `no_ctx_call_under_lock`）；
  - **严禁**遗漏 `rows.Close()` / `rows.Err()` 检查（遵守 `.golangci.yml` `rowserrcheck` & `sqlclosecheck`）。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/local/sqlite_store.go` | `local` | `OpenSQLiteStore`（WAL/`busy_timeout`/建表/`SetMaxOpenConns(1)`）、`LoadCursor`/`SaveCursor`、`Close` |
| Create | `internal/runtime/local/sqlite_state.go` | `local` | `SQLiteStateManager`（实现 `actorrt.StateManager`：带 `gen` 代数保护的 staged 缓冲、单事务原子 `Save`、`Flush`、`Contains`/`Get`/`Remove`） |
| Create | `internal/runtime/local/cas_blob.go` | `local` | `LocalCASBlobStore`（实现 `spi.BlobStore`：`RWMutex` + 原子写数据与 `.meta.json`、SHA-256/`Stat` 完整性校验、`ErrBlobNotFound`/`ErrBlobCorrupted`） |
| Create | `internal/runtime/local/claimcheck.go` | `local` | `OffloadIfNeeded` 与 `ResolvePayload`（`4096` 字节卸载/还原、拒绝矛盾双载荷与回读摘要校验） |
| Create | `internal/runtime/local/local_test.go` | `local_test` | SQLite 状态机+游标持久化、CAS 并发/防篡改、Claim-Check 往返与 5 探针对抗矩阵 `TestLocalRuntime_Adversarial` |
| Modify | `go.mod` | — | 引入纯 Go `modernc.org/sqlite` |
| Modify | `go.sum` | — | 由 `go mod tidy` 更新依赖校验和 |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/local/sqlite_store.go`

- `func OpenSQLiteStore(ctx context.Context, dbPath string) (*SQLiteStore, error)`：
  - 若 `strings.TrimSpace(dbPath) == ""` 返回错误；当 `dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:")` 时自动 `os.MkdirAll(filepath.Dir(dbPath), 0o750)`（避免 Windows 下 `file:` URI 含冒号导致建目录报错）；
  - 使用 `sql.Open("sqlite", dbPath)` 并强制 **`db.SetMaxOpenConns(1)`**（单写连接，消除 Windows/Linux 并发事务 `SQLITE_BUSY` 抖动）；
  - 通过 `ExecContext` 依次执行 PRAGMA：`PRAGMA journal_mode=WAL;`（不对返回值强制断言 `"wal"`，以兼容 `:memory:` 返回 `"memory"`）、`PRAGMA busy_timeout=5000;`、`PRAGMA synchronous=NORMAL;`、`PRAGMA foreign_keys=ON;`（任一失败必须先 `db.Close()` 再返回错误）；
  - 幂等建表：
    ```sql
    CREATE TABLE IF NOT EXISTS actor_state (
        actor_type TEXT NOT NULL,
        actor_id   TEXT NOT NULL,
        state_key  TEXT NOT NULL,
        value_json BLOB NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (actor_type, actor_id, state_key)
    );
    CREATE TABLE IF NOT EXISTS collector_cursors (
        collector_id TEXT PRIMARY KEY,
        cursor_value TEXT NOT NULL,
        updated_at   INTEGER NOT NULL
    );
    ```
- 游标与状态管理器工厂：
  - `LoadCursor(ctx context.Context, collectorID string) (string, bool, error)`：空白 `collectorID` 返回错误；`sql.ErrNoRows` 返回 `("", false, nil)`；
  - `SaveCursor(ctx context.Context, collectorID, cursor string) error`：空白 `collectorID` 返回错误；`INSERT ... ON CONFLICT(collector_id) DO UPDATE SET cursor_value = excluded.cursor_value, updated_at = excluded.updated_at`；
  - `StateManager(actorType, actorID string) (actorrt.StateManager, error)`：空白 `actorType`/`actorID` 返回错误；返回绑定该 `(actorType, actorID)` 命名空间的 `*SQLiteStateManager`；
  - `Close() error`：幂等关闭底层 `*sql.DB`（确保 Windows `t.TempDir()` 清理零文件锁残留）。

### 3.2 `internal/runtime/local/sqlite_state.go`

- 严格对齐分片 `003` 冻结的 `actorrt.StateManager` 契约：
  - 每个方法入口先检查 `if err := ctx.Err(); err != nil { return err }`；
  - `Get`、`Contains`、`Set`、`Remove` 统一校验 `strings.TrimSpace(key) != ""`；`Get` 额外校验 `out != nil`；
  - 内部以 `mu sync.Mutex` 保护单调代数 `nextGen uint64`、`staged map[string]stagedWrite`（`{data []byte; gen uint64}`）与 `stagedDeletes map[string]uint64`（值为删除发生时的 `gen`）；**严禁在持锁期间调用任何 `sql.DB`/`sql.Tx` 方法**（满足 `no_ctx_call_under_lock`）；
  - **读己之写语义**：`Get`/`Contains` 先在锁内查 `stagedDeletes`（命中返回 `actorrt.ErrStateNotFound`/`false`），再查 `staged`（命中则解锁后 JSON 解码至 `out`），最后解锁查 SQLite `actor_state` 表（`sql.ErrNoRows` 必须翻译为 `actorrt.ErrStateNotFound`）；
  - `Set(ctx, key, val)`：JSON 序列化 `val` 后，锁内 `m.nextGen++`、写 `m.staged[key] = stagedWrite{data: raw, gen: m.nextGen}` 并 `delete(m.stagedDeletes, key)`；
  - `Remove(ctx, key)`：锁内 `m.nextGen++`、记 `m.stagedDeletes[key] = m.nextGen` 并 `delete(m.staged, key)`；
  - `Save(ctx)`：
    1. 锁内快照复制 `writes := maps.Clone(m.staged)` 与 `deletes := maps.Clone(m.stagedDeletes)`（若两者皆空直接返回 `nil`）；
    2. 锁外开启事务 `tx, err := m.db.BeginTx(ctx, nil)`（配合 `defer func() { _ = tx.Rollback() }()`），先按排序键执行所有 `DELETE`，再按排序键执行所有 `INSERT ... ON CONFLICT DO UPDATE`，最后 `tx.Commit()`；
    3. **仅在 `tx.Commit() == nil` 后**加锁按代数精准清理：对每个已提交写键 `k`，**仅当 `m.staged[k].gen == w.gen` 时**删除 `m.staged[k]`；对每个已提交删键 `k`，**仅当 `m.stagedDeletes[k] == g` 时**删除 `m.stagedDeletes[k]`（完整保留提交期间并发到达的新写/新删！）；若事务任一步骤失败，**保留 `staged`/`stagedDeletes` 不动**直至调用方显式 `Flush`；
  - `Flush(ctx)`：检查 `ctx.Err()` 后加锁清空 `staged` 与 `stagedDeletes`。

### 3.3 `internal/runtime/local/cas_blob.go`

- 哨兵错误：`ErrBlobNotFound = errors.New("local: blob not found")`、`ErrBlobCorrupted = errors.New("local: blob digest mismatch")`；
- `func NewLocalCASBlobStore(rootDir string) (*LocalCASBlobStore, error)`：空白 `rootDir` 返回错误；目录布局 `<rootDir>/sha256/<hex[0:2]>/<hex>`（数据文件）与 `<rootDir>/sha256/<hex[0:2]>/<hex>.meta.json`（`{digest, size_bytes, content_type}`）；内部持有 `mu sync.RWMutex` **仅保护纯 `os.*` 文件操作**（锁内零 `ctx` 调用，满足 `no_ctx_call_under_lock`）；文件读取使用 `os.OpenRoot` 或显式 `//nolint:gosec // G304: digest validated via spi.ValidateDigest` 满足 `gosec` + `nolintlint`。
- `Put(ctx, data, contentType) (spi.BlobRef, error)`：
  1. 锁外检查 `ctx.Err()`、规范化空/空白 `contentType` 为 `"application/octet-stream"`、计算 `digest := "sha256:" + hex.EncodeToString(sha256.Sum256(data)[:])`；
  2. `mu.Lock(); defer mu.Unlock()`：若 `finalPath` 与 `metaPath` 均已存在（**first-writer-wins 幂等语义**），读取并校验已有 `.meta.json`（不匹配则报 `ErrBlobCorrupted`）直接返回已有 `BlobRef`；
  3. 否则创建分片目录，对数据文件（`.tmp-*`）与 `.meta.json`（`.tmp-meta-*`）**均采用 `os.CreateTemp` → `Write` → `Sync` → `Close` → `os.Rename` 原子落盘**（先写数据文件、再写元数据文件，失败路径清理临时文件），返回 `BlobRef`。
- `Get(ctx, digest) ([]byte, error)`：锁外检查 `ctx.Err()` 与 `spi.ValidateDigest(digest)`；`mu.RLock()` 读取数据文件（不存在返回 `ErrBlobNotFound`）后立即 `mu.RUnlock()`；锁外重算 SHA-256 比对 `digest`，不一致返回 `ErrBlobCorrupted`。
- `Stat(ctx, digest) (spi.BlobRef, error)`：锁外检查 `ctx.Err()` 与 `spi.ValidateDigest(digest)`；`mu.RLock(); defer mu.RUnlock()` 同时核对 `finalPath`（`os.Stat`）与 `metaPath` 均存在（任一缺失返回 `ErrBlobNotFound`），解码 `.meta.json` 并校验 `meta.Digest == digest && meta.SizeBytes == fi.Size()`，不匹配返回 `ErrBlobCorrupted`。
- `Delete(ctx, digest) error`：锁外检查 `ctx.Err()` 与 `spi.ValidateDigest(digest)`；`mu.Lock(); defer mu.Unlock()` 幂等删除 `metaPath` 与 `finalPath`（`os.ErrNotExist` 忽略）。

### 3.4 `internal/runtime/local/claimcheck.go`

- `func OffloadIfNeeded(ctx context.Context, store spi.BlobStore, ev *protocol.EventEnvelope) error`：
  - 入口检查 `if err := ctx.Err(); err != nil { return err }` 与 `ev != nil`；
  - 若 `strings.TrimSpace(ev.PayloadRef) != ""`：
    - 若同时 `len(ev.Payload) > 0` 返回错误（拒绝矛盾双载荷）；
    - 若 `len(ev.Payload) == 0` 则校验 `spi.ValidateDigest(ev.PayloadRef)`（合法则幂等返回 `nil`，非法则 fail-closed 报错）；
  - 若 `len(ev.Payload) <= spi.ClaimCheckThresholdBytes` 直接返回 `nil`（不触碰 `store`，允许 `store == nil`）；
  - 若 `len(ev.Payload) > spi.ClaimCheckThresholdBytes`：要求 `store != nil`，调用 `store.Put(ctx, ev.Payload, "application/octet-stream")`；**仅在成功后**写 `ev.PayloadRef = ref.Digest` 并置 `ev.Payload = nil`（失败时 `ev` 零污染）。
- `func ResolvePayload(ctx context.Context, store spi.BlobStore, ev protocol.EventEnvelope) ([]byte, error)`：
  - 入口检查 `ctx.Err()`；若 `len(ev.Payload) > 0 && strings.TrimSpace(ev.PayloadRef) != ""` 返回错误（拒绝矛盾双载荷）；
  - 若 `len(ev.Payload) > 0` 返回 `bytes.Clone(ev.Payload)`；
  - 否则若 `strings.TrimSpace(ev.PayloadRef) != ""`：先校验 `spi.ValidateDigest(ev.PayloadRef)` 与 `store != nil`，调用 `store.Get(ctx, ev.PayloadRef)` 后**重算 SHA-256 比对 `ev.PayloadRef`**，不一致返回 `ErrBlobCorrupted`；
  - 两者皆空返回明确错误。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/local/local_test.go` 包含核心单测与 `TestLocalRuntime_Adversarial`（顶部 5 行注释映射 Probe 1–5）：

1. **`SQLiteStateManager` 与 `actorrt.Runtime` 真实闭环（Probe 1, 2, 3 & 4）**：
   - 将 `SQLiteStateManager` 直接注入 `actorrt.NewRuntime`，执行 `Load` → `EnqueueOutbox` → `SaveAtomic` → `Close()` → **重新 `OpenSQLiteStore` 冷重启** → `Load`，验证状态与 Outbox 100% 持久化恢复；同时测试 `:memory:` 数据库正常开启与读写；
   - 跨 Actor 命名空间隔离（Probe 2）：相同 `state_key` 在 `("gate", "1")` 与 `("timeout", "1")` 间零覆盖、零泄漏；空白 `key` 与 `out == nil` 报错；
   - 游标覆盖写与冷重启读取（`LoadCursor`/`SaveCursor`）；
   - `Save` 遇已取消 `ctx` 失败时保留 `staged`，随后 `Flush` 彻底回滚；`Set` → `Remove` → `Save` 后 `Contains == false`、`Get` 返回 `actorrt.ErrStateNotFound`；验证代数 `gen` 保护在并发 `Save` + `Set` 场景下不丢失新写（`-race`）。
2. **`LocalCASBlobStore` 并发、防篡改与防路径穿越（Probe 1, 2, 3 & 4）**：
   - 多协程并发 `Put` 相同内容（含不同 `contentType`）+ `Stat` + `Get` + `Delete` 在 `-race` 与 Windows 下零共享锁报错；验证 first-writer-wins 幂等元数据；
   - 手动篡改磁盘数据文件或 `.meta.json`（修改 `size_bytes` / `digest`）后调用 `Get` / `Stat` 必须返回 `errors.Is(err, ErrBlobCorrupted)`；
   - 传入 `"sha256:../../secret"` 等非法摘要在 `Get`/`Stat`/`Delete` 均被拦截；`Delete` 幂等删除。
3. **Claim-Check 精确边界与防篡改（Probe 3 & 4）**：
   - `4096` 字节内联保留；`4097` 字节自动卸载至 `LocalCASBlobStore` 且 `ev.Validate()` 通过、`ResolvePayload` 100% 无损还原；
   - 矛盾双载荷（`Payload` 与 `PayloadRef` 同时非空）在 `OffloadIfNeeded` 与 `ResolvePayload` 均被拒绝；非法 `PayloadRef` 被拒绝；
   - 注入假 `spi.BlobStore` 返回篡改字节时，`ResolvePayload` 必须返回 `errors.Is(err, ErrBlobCorrupted)`；`store.Put` 失败时 `ev` 零污染。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、`rowserrcheck`/`sqlclosecheck`/`no_ctx_call_under_lock`/`gosec`/`deadcode -test` 全绿且 `< 30s`（Windows `t.TempDir()` 零文件锁残留）。
