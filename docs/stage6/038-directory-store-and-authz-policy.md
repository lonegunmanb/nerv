# 分片 038：`internal/store` 目录权限存储扩展与 `internal/authz` 策略裁决内核

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §5 以及 [../stage4/025-store-abstraction-and-sqlite-adapter.md](../stage4/025-store-abstraction-and-sqlite-adapter.md)。
> **前置依赖**：Stage 4（`025` `internal/store`、`storetest`、`SQLiteStore`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 数据库无关** 的方式为 `nerv` 引入类 `erya` 的**层次目录树 + `public`/`internal`/`private` 三级可见性 + `VaultFence` 权限隔离**底座，确保 SQLite 与未来 PostgreSQL 驱动零差异共用同一套一致性套件：

1. **`internal/store` 增量扩展（`store.go`、`mem_store.go`、`storetest/conformance.go`）**：新增 `Visibility`（`public`/`internal`/`private`）、`PrincipalType`、`Role`（`viewer`/`operator`/`owner`）、`NormalizeDirPath`（下沉至 `internal/store` 消除 `store`↔`authz` 循环依赖）、`DirectoryRecord`、`DirectoryGrant` 与 `DirectoryStore` 子接口（嵌入 `store.Store`）；在 `UnitRecord` 上增量追加 `DirPath`（空时默认 `"/"`）与 `Visibility`（空表示继承所属目录默认可见性），100% 向后兼容 Stage 4–5！
2. **`SQLiteStore` 平滑迁移扩展（`sqlite_store_ext.go`）**：幂等建表 `nerv_directories`（预置根目录 `"/"` 为 `internal`）与 `nerv_directory_grants`，通过 `PRAGMA table_info(managed_units)` 幂等检查并条件执行 `ALTER TABLE` 追加 `dir_path` / `visibility` 列（零破坏旧库、不修改 `sqlite_store.go`），直接跑通 `storetest.RunStoreConformance`。
3. **纯函数权限裁决内核（`internal/authz/policy.go`）**：零外部依赖、零网络/数据库 I/O，提供 `Principal`、`AccessDecision`、`NormalizeDirPath`（委托 `store.NormalizeDirPath`）、`AncestorsOf`、`EffectiveVisibility`（单调收窄 + `private` 硬封壳）与 `EvaluateAccess`（精确冻结 `VaultFence` 对继承与 `internal` 隐式读的截断真值表）。

- **绝对禁止事项**：
  - **严禁**在 `internal/store/` 或 `internal/authz/` 非测试代码中导入 `database/sql`、`modernc.org/sqlite`、`net/http`、`testing` 或 `nib`；
  - **严禁**允许子目录或神经的可见性突破上级 `private` 硬封壳，或允许 `PrincipalAgent` 获得 `CanGovern`（即使设置 `IsLocalDevOwner`！）；
  - **严禁**对未授权目录暴露存在性（由上层控制面统一依据 `AccessDecision.CanRead == false` 映射通用 `404`）。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/store/store.go` | `store` | 新增 `Visibility`/`PrincipalType`/`Role`/`NormalizeDirPath`/`DirectoryRecord`/`DirectoryGrant`/`DirectoryStore` 与 `UnitRecord.{DirPath,Visibility}` |
| Modify | `internal/store/mem_store.go` | `store` | `MemStore` 实现 `DirectoryStore`（预置根 `"/"`，`ctx.Err()` 锁前检查，深拷贝隔离） |
| Modify | `internal/store/storetest/conformance.go` | `storetest` | 新增 `DirectoryAndGrantLifecycle` 一致性子测试（含 `CreatedAt` 保留、根保护与冷重启恢复） |
| Modify | `internal/runtime/local/sqlite_store_ext.go` | `local` | 幂等建表 `nerv_directories`/`nerv_directory_grants`、`PRAGMA table_info` 幂等列迁移、根 `"/"` 预置与 `DirectoryStore` 实现 |
| Create | `internal/authz/policy.go` | `authz` | `Principal`、`AccessDecision`、`NormalizeDirPath`、`AncestorsOf`、`EffectiveVisibility`、`EvaluateAccess`、`CanMoveUnit` |
| Create | `internal/authz/policy_test.go` | `authz_test` | `private` 硬封壳、`VaultFence` 真值表、单调收窄、Agent 治理封禁、`authz` 零禁导检查与 5 探针对抗矩阵 `TestAuthz_Adversarial` |
| Modify | `internal/runtime/local/sqlite_conformance_test.go` | `local_test` | 覆盖 Stage 4 旧库（无 `dir_path`/`visibility` 列）平滑迁移 + 全量 `RunStoreConformance`（含冷重启） |

---

## 3. 保姆级实现细则

### 3.1 `internal/store` 目录契约与 `NormalizeDirPath`（UTC 微秒归一化）

- 路径规范化 **`store.NormalizeDirPath(raw string) (string, error)`**（严格按序执行）：
  1. 去首尾空白，将 `\` 替换为 `/`；若为 `""` 或 `"/"` 返回 `"/"`；
  2. 必须以 `"/"` 开头，**在剥离末尾单个 `"/"` 之前先拒绝任何 `"//"`**（彻底拦截 `"//"`、`"//a"`、`"/a//"` 与 UNC `"\\server\\share"`！）；
  3. 切分段并校验 `1 <= len(segments) <= 8`（`"/"` 深度为 `0`）；每段须匹配 `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`、**不得含 `".."`、不得以 `"."` 结尾**，且按 `strings.ToUpper(strings.Split(seg, ".")[0])` 拒绝全部 Windows 保留设备名（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`，含 `CON.txt` 变体）；违例返回 `ErrInvalidArgument`。
- 枚举、记录与接口：
  ```go
  type Visibility string
  const (
      VisibilityPublic   Visibility = "public"
      VisibilityInternal Visibility = "internal"
      VisibilityPrivate  Visibility = "private"
  )

  type PrincipalType string
  const (
      PrincipalUser  PrincipalType = "user"
      PrincipalAgent PrincipalType = "agent"
  )

  type Role string
  const (
      RoleViewer   Role = "viewer"
      RoleOperator Role = "operator"
      RoleOwner    Role = "owner"
  )

  type DirectoryRecord struct {
      Path       string     `json:"path"`        // 经 NormalizeDirPath 规范化，如 "/"、"/ops/ci"
      Visibility Visibility `json:"visibility"`  // 目录可见性，同时作为内部神经默认可见性
      VaultFence bool       `json:"vault_fence"` // true 时切断上级目录授权继承与隐式 internal 读
      CreatedAt  time.Time  `json:"created_at"`
      UpdatedAt  time.Time  `json:"updated_at"`
      ArchivedAt *time.Time `json:"archived_at,omitempty"`
  }

  type DirectoryGrant struct {
      DirPath       string        `json:"dir_path"`
      PrincipalType PrincipalType `json:"principal_type"`
      PrincipalID   string        `json:"principal_id"`
      Role          Role          `json:"role"`
      CreatedAt     time.Time     `json:"created_at"`
  }

  type DirectoryStore interface {
      UpsertDirectory(ctx context.Context, rec DirectoryRecord) error
      GetDirectory(ctx context.Context, path string) (DirectoryRecord, bool, error)
      ListDirectories(ctx context.Context) ([]DirectoryRecord, error) // 按 Path 字典序非 nil
      UpsertGrant(ctx context.Context, grant DirectoryGrant) error
      DeleteGrant(ctx context.Context, dirPath string, pType PrincipalType, pID string) error
      ListGrants(ctx context.Context, dirPath string) ([]DirectoryGrant, error) // 按 (PrincipalType, PrincipalID) 排序非 nil
  }
  ```
- **冻结校验与冲突语义**：
  - `DirectoryRecord.Validate()`：规范 `Path`、合法 `Visibility`、`!CreatedAt.IsZero() && !UpdatedAt.IsZero()`、`ArchivedAt` 非 `nil` 时须 `!ArchivedAt.IsZero()`、**禁止归档根目录（`Path == "/" && ArchivedAt != nil` → `ErrInvalidArgument`）**；时间统一 `t.UTC().Truncate(time.Microsecond)`；
  - `DirectoryGrant.Validate()`：规范 `DirPath`、合法 `PrincipalType`/`Role`、`strings.TrimSpace(PrincipalID) != ""`、`!CreatedAt.IsZero()`；
  - `UpsertDirectory`：冲突时**保留原有 `CreatedAt`**，更新 `Visibility`/`VaultFence`/`UpdatedAt`/`ArchivedAt`；
  - `UpsertGrant`：冲突时**保留原有 `CreatedAt`**，更新 `Role`；
  - `DeleteGrant`：不存在时幂等返回 `nil`；非法 `dirPath`/`pType`/空白 `pID` 返回 `ErrInvalidArgument`；
  - `UnitRecord` 增量字段：`DirPath string \`json:"dir_path"\``（空串按 `"/"` 处理，非空须经 `NormalizeDirPath`）、`Visibility Visibility \`json:"visibility,omitempty"\``（空串继承目录，非空须合法）；
  - `MemStore`：所有方法入口先检查 `ctx.Err()` 再加锁 `mu`，预置根 `"/"`（`VisibilityInternal`, `VaultFence: false`），深拷贝 `ArchivedAt` 指针与返回切片。

### 3.2 `internal/authz/policy.go`（纯函数确定性裁决与完整真值表）

- 冻结结构体：
  ```go
  type Principal struct {
      Type            store.PrincipalType `json:"type"`
      ID              string              `json:"id"`
      IsLocalDevOwner bool                `json:"is_local_dev_owner"`
  }

  type AccessDecision struct {
      EffectiveVisibility store.Visibility `json:"effective_visibility"`
      EffectiveRole       store.Role       `json:"effective_role,omitempty"`
      CanRead             bool             `json:"can_read"`
      CanOperate          bool             `json:"can_operate"`
      CanGovern           bool             `json:"can_govern"`
  }
  ```
- `NormalizeDirPath(raw string) (string, error)`：直接委托 `store.NormalizeDirPath(raw)`；
- `AncestorsOf(dirPath string) ([]string, error)`：先规范化再返回从 `"/"` 到 `dirPath` 的有序路径链；
- **`EffectiveVisibility(dirChain []store.DirectoryRecord, unitVis store.Visibility) store.Visibility`**：
  - **Fail-Closed**：`len(dirChain) == 0` 或任一可见性枚举非法时直接返回 `store.VisibilityPrivate`；
  - 优先级 `private (0) < internal (1) < public (2)`，从根到叶逐级取 `min`（任何祖先为 `private` 即锁定硬封壳）；若 `unitVis != ""` 再与 `unitVis` 取 `min`。
- **`EvaluateAccess(p Principal, dirChain []store.DirectoryRecord, grantsByDir map[string][]store.DirectoryGrant, unitVis store.Visibility) AccessDecision`**：
  1. **`IsLocalDevOwner` 规则**：仅当 `p.IsLocalDevOwner && (p.Type == store.PrincipalUser || p.Type == "")` 时授予全量 `RoleOwner`（`CanRead = CanOperate = CanGovern = true`）；**若 `p.Type == store.PrincipalAgent`，严禁因 `IsLocalDevOwner` 获得 `CanGovern`（Agent 永不可治理目录！）**；
  2. **未认证 / 非法主体 / 空链 Fail-Closed**：当 `!p.IsLocalDevOwner` 且（`strings.TrimSpace(p.ID) == ""` 或 `p.Type` 非 `user`/`agent` 或 `len(dirChain) == 0`）时，全部返回 `false`（即便 `VisibilityPublic` 亦拒绝未认证空白主体！）；
  3. **有效角色与 `hasVaultFence`**：
     - `hasVaultFence := false`（遍历 `dirChain` 含叶目录自身，任一 `d.VaultFence == true` 即置 `true`）；
     - 从叶目录向上回溯 `dirChain`，收集匹配 `(p.Type, p.ID)` 的最高 `Role`（`owner > operator > viewer`）；**一旦遇到某目录 `d.VaultFence == true`，在计入该目录自身授权后立即停止向更上层祖先回溯！**
  4. **精确 `CanRead` / `CanOperate` / `CanGovern` 真值表**：
     - `VisibilityPublic`：`CanRead = true`（任意已认证 `user`/`agent`；`VaultFence` 仍截断祖先的 `Operator`/`Owner` 继承）；
     - `VisibilityInternal`：**`CanRead = (effectiveRole >= RoleViewer) || (p.Type == store.PrincipalUser && !hasVaultFence)`**（一旦目录链含 `VaultFence == true`，同时切断祖先授权与工作区隐式 `internal` 读，仅围栏内显式授权成员可读！）；
     - `VisibilityPrivate`：**`CanRead = (effectiveRole >= RoleViewer)`**；
     - `CanOperate = CanRead && effectiveRole >= RoleOperator`；
     - `CanGovern = CanRead && effectiveRole == RoleOwner && p.Type == store.PrincipalUser`。
- **`CanMoveUnit(p Principal, srcDecision, dstDecision AccessDecision) bool`**：返回 `srcDecision.CanGovern && dstDecision.CanGovern`。

### 3.3 `internal/runtime/local/sqlite_store_ext.go`（DDL、幂等列迁移与根预置）

- 在 `sqlite_store_ext.go` 的初始化扩展钩子（由 `initializeSQLite` 调用，零改动 `sqlite_store.go`）中幂等执行：
  ```sql
  CREATE TABLE IF NOT EXISTS nerv_directories (
      path        TEXT PRIMARY KEY,
      visibility  TEXT NOT NULL,
      vault_fence INTEGER NOT NULL DEFAULT 0,
      created_at  INTEGER NOT NULL,
      updated_at  INTEGER NOT NULL,
      archived_at INTEGER
  );
  CREATE TABLE IF NOT EXISTS nerv_directory_grants (
      dir_path       TEXT NOT NULL,
      principal_type TEXT NOT NULL,
      principal_id   TEXT NOT NULL,
      role           TEXT NOT NULL,
      created_at     INTEGER NOT NULL,
      PRIMARY KEY (dir_path, principal_type, principal_id)
  );
  ```
- **Stage 4/5 旧库幂等列迁移**：查询 `PRAGMA table_info(managed_units)`，若缺失 `dir_path` 执行 `ALTER TABLE managed_units ADD COLUMN dir_path TEXT NOT NULL DEFAULT '/'`，若缺失 `visibility` 执行 `ALTER TABLE managed_units ADD COLUMN visibility TEXT NOT NULL DEFAULT ''`（新建库建表语句同时包含两列）；
- **根目录预置**：`INSERT OR IGNORE INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at) VALUES ('/', 'internal', 0, ?, ?)`（UTC `UnixMicro()`）；
- 更新 `UpsertUnit`/`GetUnit`/`ListUnits` 读写 `dir_path` 与 `visibility`（读写空 `dir_path` 均归一化为 `"/"`），并实现 `DirectoryStore` 全部 6 个方法（严格检查 `rows.Close()`/`rows.Err()` 与 `CreatedAt` 冲突保留）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/authz/policy_test.go`（含 `TestAuthz_Adversarial`，顶部映射 Probe 1–5）**：
   - **Probe 1（`private` 硬封壳与单调收窄）**：`/sec`（`private`）下的 `/sec/sub`（`public`）与神经（`public`）有效可见性恒为 `private`；`/ops`（`public`）下神经可收窄为 `private`；空链返回 `private` + 全 `false`；
   - **Probe 2（`VaultFence` 截断真值表与 Agent 封禁）**：`/personal/trading`（`internal`, `VaultFence: true`）同时切断根 `"/"` `Owner` 继承与未授权工作区 `user` 隐式 `internal` 读，仅围栏内显式授权可读；`PrincipalAgent` 即使带 `RoleOwner` 或 `IsLocalDevOwner: true`，`CanGovern` 仍为 `false`；空白 `Principal.ID` 即使对 `public` 亦返回 `CanRead == false`；
   - **Probe 3（路径规范化边界与双边 `Owner` 移动）**：`NormalizeDirPath` 拦截 `"//"`、`"//a"`、`"/a//"`、`"\\server\\share"`、`"../escape"`、`"CON.txt"`、`"/a/foo."`、超 8 层深度；`CanMoveUnit` 仅在双边 `CanGovern == true` 返回 `true`；断言 `internal/authz` 非测试源码零导入 `database/sql`/`modernc.org/sqlite`/`net/http`/`testing`/`nib`。
2. **`internal/runtime/local/sqlite_conformance_test.go`（Probe 4 & 5；`internal/store/store_test.go` 无需修改即可自动执行新增的 `DirectoryAndGrantLifecycle` 一致性子测试）**：
   - **Probe 4（深拷贝与故障回滚隔离）**：验证 `MemStore`/`SQLiteStore` 冲突 `UpsertDirectory`/`UpsertGrant` 保留原 `CreatedAt`、尝试归档根 `"/"` 返回 `ErrInvalidArgument`、修改返回的 `ArchivedAt` 指针不污染内部状态、取消 `ctx` 零写入；
   - **Probe 5（真实文件库冷重启 + Stage 4 旧库平滑升级）**：先手建不含 `dir_path`/`visibility` 列的 Stage 4 旧表并插入一条单元记录 → `OpenSQLiteStore` 升级打开 → 断言该旧单元自动读出 `DirPath == "/"`、根目录 `"/"` 预置就绪，随后跑通全量 `storetest.RunStoreConformance` 与冷重启恢复；执行 `go run ./scripts/check-go-quality.go --full` 全绿 `< 30s`。
