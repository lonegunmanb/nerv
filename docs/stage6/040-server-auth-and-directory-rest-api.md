# 分片 040：`internal/server` 鉴权视角中间件与目录权限治理 REST API

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §5、[038-directory-store-and-authz-policy.md](./038-directory-store-and-authz-policy.md) 以及 [039-reflex-cooldown-and-mirrored-watch-tree.md](./039-reflex-cooldown-and-mirrored-watch-tree.md)。
> **前置依赖**：Stage 6（`038` `internal/store.DirectoryStore` + `internal/authz`、`039` `watch.Manager.MoveUnit`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片建立 `internal/server` 的 **100% 数据库无关** 控制面底座（仅依赖 `store.Store`、`internal/authz` 与窄接口 `UnitMover`，**零 SQLite 导入、零 `nib` 导入、零第三方路由库**），交付鉴权/视角切换中间件与类 `erya` 目录权限治理 REST API：

1. **鉴权与视角切换中间件（`internal/server/middleware.go`）**：
   - 支持 `--dev` 本机默认 `Owner` 免登（`IsLocalDevOwner: true`）与静态 Bearer Token 鉴权（`subtle.ConstantTimeCompare` 防时序侧信道；非 `--dev` 或显式提供无效 Bearer Token 严格 `401 Unauthorized` Fail-Closed！）；
   - 支持 WebUI 顶栏 **身份视角切换器**（仅当 `DevMode && AllowViewpointSwitch` 且基础主体为 `IsLocalDevOwner` 时放行，通过 `X-Nerv-Act-As-Type` / `X-Nerv-Act-As-ID` 将当前请求降权为任意 `user`/`agent` 主体实时验证 `public`/`internal`/`private` + `VaultFence` 裁剪；严禁非 Dev 或普通 Token 伪造提权！）；
   - 统一 JSON 错误信封 `{ "error": { "code": "...", "message": "..." } }` 与 `GET /api/v1/whoami`。
2. **目录权限治理与跨目录移动 REST API（`internal/server/dir_handlers.go`）**：
   - 提供 `GET/POST /api/v1/directories`、`GET /api/v1/directories/detail?path=...`、`PATCH /api/v1/directories/settings?path=...`、`GET/PUT/DELETE /api/v1/directories/grants?path=...` 与 `POST /api/v1/units/move`（统一用 `?path=/ops/ci` 查询参数彻底规避 Go `ServeMux` 与代理对 `%2F` 的二次解码陷阱！）；
   - 严格落实 **无权直访返回通用 `404` 零存在性泄露**、有读无治理权返回 `403 Forbidden`、禁止给 `agent` 授予 `owner`、跨目录移动双边 `Owner` 校验（`authz.CanMoveUnit`）与已 `ARCHIVED` 单元拒绝移动（`409 Conflict`）。

- **绝对禁止事项**：
  - **严禁**在 `internal/server/` 非测试源码中导入 `database/sql`、`modernc.org/sqlite`、`internal/runtime/local` 或 `nib`；
  - **严禁**在提供无效 `Authorization: Bearer <bad>` 时静默回退到 `--dev` `Owner`；
  - **严禁**在 HTTP 单元测试中启动真实 TCP `httptest.NewServer`（必须默认使用进程内 `httptest.ResponseRecorder`）。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/server/middleware.go` | `server` | `AuthConfig`/`TokenEntry`、`AuthMiddleware`（`--dev` + Bearer + 降权视角切换）、JSON 错误信封与 `WithPrincipal`/`RequestPrincipal` |
| Create | `internal/server/dir_handlers.go` | `server` | `UnitMover` 窄接口、`DirHandler`（`whoami`、目录 CRUD/设置、授权直授+继承视图、跨目录 `move`）与 `RegisterDirRoutes` |
| Create | `internal/server/dir_handlers_test.go` | `server_test` | 基于 `httptest.ResponseRecorder` 的全量契约单测与 5 探针对抗矩阵 `TestServerDirAuth_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/server/middleware.go`（Fail-Closed 鉴权 + 严格降权视角切换）

- 导出类型与函数：
  ```go
  type TokenEntry struct {
      Token     string          `json:"-"`
      Principal authz.Principal `json:"principal"`
  }

  type AuthConfig struct {
      DevMode              bool
      AllowViewpointSwitch bool
      Tokens               []TokenEntry
  }

  type ErrorEnvelope struct {
      Error ErrorDetail `json:"error"`
  }
  type ErrorDetail struct {
      Code    string `json:"code"`
      Message string `json:"message"`
  }
  ```
- `AuthMiddleware(cfg AuthConfig) func(http.Handler) http.Handler` 精确判定顺序：
  1. 读取 `authHeader := strings.TrimSpace(r.Header.Get("Authorization"))`；
  2. **显式携带 `Authorization` 头时绝不回退 `--dev`**：必须以 `"Bearer "`（大小写不敏感前缀）开头且 token 非空，遍历 `cfg.Tokens` 跳过非法项（空 `Token`、空白 `Principal.ID`、或 `Principal.Type` 非 `user`/`agent`），以 `subtle.ConstantTimeCompare` 匹配；命中后**强制清空 `p.IsLocalDevOwner = false`**（仅未携带 Token 的 `--dev` 本机回退可拥有 `IsLocalDevOwner: true`，杜绝误配 Token 绕过 AuthZ 或滥用视角切换！）；未命中直接返回 `401 unauthorized`；
  3. **未携带 `Authorization` 头**：若 `!cfg.DevMode` 返回 `401 unauthorized`；若 `cfg.DevMode` 赋予 `p = authz.Principal{Type: store.PrincipalUser, ID: "local-dev-owner", IsLocalDevOwner: true}`；
  4. **视角切换器（仅降权、永不提权）**：仅当 `cfg.DevMode && cfg.AllowViewpointSwitch && p.IsLocalDevOwner` 时读取 `actType := strings.TrimSpace(r.Header.Get("X-Nerv-Act-As-Type"))` 与 `actID := strings.TrimSpace(r.Header.Get("X-Nerv-Act-As-ID"))`；若任一非空，校验 `actType` 为 `user`/`agent` 且 `actID != ""`（非法值返回 `400 invalid_argument`），并将主体替换为 `authz.Principal{Type: store.PrincipalType(actType), ID: actID, IsLocalDevOwner: false}`；若非 `IsLocalDevOwner` 主体携带上述头，直接忽略（绝不允许提权或冒充！）；
  5. 写入 `WithPrincipal(r.Context(), p)` 调用下一跳。
- 统一响应辅助：`WriteJSON(w, status, v)`（`Content-Type: application/json; charset=utf-8`，`SetEscapeHTML(false)`）、`WriteError(w, status, code, msg)`、`WriteNotFound(w)`（固定返回 `404` + `{ "code": "not_found", "message": "resource not found" }`，确保不存在与无权读取字节级一致！）。

### 3.2 `internal/server/dir_handlers.go`（零存在性泄露 + `UnitMover` 窄接口）

- 依赖契约（100% 数据库无关）：
  ```go
  type UnitMover interface {
      MoveUnit(ctx context.Context, unitID, targetDirPath string) (watch.WatchEntry, error)
  }

  type DirHandlerConfig struct {
      Store                store.Store
      Mover                UnitMover // 可为 nil（只读测试模式时 move 返回 503）
      DBDriver             string    // 如 "sqlite" / "postgres" / "memory"
      DevMode              bool
      AllowViewpointSwitch bool
      Now                  func() time.Time
  }
  ```
- 公共目录链评估辅助 `resolveDirAccess(ctx, st, p, rawPath, unitVis) (normPath string, chain []store.DirectoryRecord, grantsByDir map[string][]store.DirectoryGrant, dec authz.AccessDecision, exists bool, err error)`：
  - 先经 `store.NormalizeDirPath(rawPath)` 规范化（非法返回 `store.ErrInvalidArgument` → `400`）；
  - 逐级读取 `authz.AncestorsOf(normPath)` 的 `DirectoryRecord`（缺失或任一祖先/自身已 `ArchivedAt != nil` 均置 `exists = false`）与 `ListGrants`；
  - 计算 `dec = authz.EvaluateAccess(p, chain, grantsByDir, unitVis)`；
  - **统一泄露防线**：上层所有目录读/写接口在 `!exists || !dec.CanRead` 时一律调用 `WriteNotFound(w)` 返回通用 `404`；仅当 `exists && dec.CanRead && !dec.CanGovern` 时返回 `403 forbidden`！
- 冻结路由清单（`RegisterDirRoutes(mux *http.ServeMux)`，Go 1.22+ 方法模式；所有 JSON 请求体路由 `POST`/`PATCH`/`PUT` 均强制 `http.MaxBytesReader(w, r.Body, 64<<10)` 并对畸形 JSON / 非法枚举 / 空白必填字段返回 `400 invalid_argument`）：
  1. `GET /api/v1/whoami`：返回 `{ "principal", "dev_mode", "allow_viewpoint_switch", "db_driver" }`；
  2. `GET /api/v1/directories`：拉取全部非归档目录与单元，仅返回 `dec.CanRead == true` 的目录数组（按 `path` 字典序，非 `nil`），每项含 `path`、`visibility`、`effective_visibility`、`vault_fence`、`can_operate`、`can_govern`、`active_unit_count`（仅计入当前主体对该单元同样 `CanRead == true` 的 `ACTIVE` 神经！），顶层附带 `archived_unit_count`（仅计入当前主体可读的已退役神经数，支撑 `nerv-04` 左下角 `🗑 已退役归档库 (N)`）；
  3. `POST /api/v1/directories`：解析 `{ "path", "visibility", "vault_fence" }`；先校验 `path` 经 `store.NormalizeDirPath` 合法且 `!= "/"`（否则 `400`），`visibility` 空串默认 `store.VisibilityInternal`、非空须为合法三值（非法返回 `400`）；解析父目录 `parentPath`，若父目录 `!parentExists || !parentDec.CanRead` 返回 `404`，无 `CanGovern` 返回 `403`；若 `st.GetDirectory(ctx, normPath)` 已存在**任意记录（含已归档 `ArchivedAt != nil`，严防幽灵授权复活！）**返回 `409 conflict`；否则写入 `st.UpsertDirectory` 返回 `201 Created`；
  4. `GET /api/v1/directories/detail`（query `path`，默认 `"/"`）：校验 `exists && CanRead`（否则 `404`），返回目录元数据、有效权限与该目录下所有当前主体 `CanRead == true` 的 `ACTIVE` 单元列表（按 `unit_id` 排序）；
  5. `PATCH /api/v1/directories/settings`（query `path`）：校验 `exists && CanRead`（`404`）与 `CanGovern`（`403`）；支持局部更新 `*store.Visibility` 与 `*bool`（`vault_fence`），非法枚举返回 `400`，更新 `UpdatedAt = now` 落盘返回 `200`；
  6. `GET /api/v1/directories/grants`（query `path`）：校验 `exists && CanRead`（`404`）且 **`CanGovern`（无治理权返回 `403`，严防普通 `Viewer`/`Agent` 枚举全库人类 `Owner` 主体 ID！）**；返回 `{ "path", "vault_fence", "fenced_at", "direct": [...], "inherited": [...] }`——按 `038` `EvaluateAccess` 1:1 向上回溯语义：若目标目录自身 `VaultFence == true`，`inherited` 为空切片 `[]` 且 `fenced_at == normPath`；否则沿祖先逐级向上收集授权（每条标注 `source_dir`），**若遇到某中间祖先 `A.VaultFence == true`，计入 `A` 自身授权后立即停止向更上层祖先回溯，并置 `fenced_at = A.Path`**；
  7. `PUT /api/v1/directories/grants`（query `path`）：校验 `exists && CanRead`（`404`）与 `CanGovern`（`403`）；校验 `principal_type`（`user`/`agent`）、`strings.TrimSpace(principal_id) != ""`、`role`（`viewer`/`operator`/`owner`），**并硬拦截 `principal_type == "agent" && role == "owner"`**（任一违例返回 `400 invalid_argument`）；写入 `st.UpsertGrant` 返回 `200`；
  8. `DELETE /api/v1/directories/grants`（query `path`, `principal_type`, `principal_id`）：先校验 `path`、`principal_type`（`user`/`agent`）与非空白 `principal_id`（违例返回 `400 invalid_argument`），再校验 `exists && CanRead`（`404`）与 `CanGovern`（`403`），调用 `st.DeleteGrant`（将 `store.ErrInvalidArgument` 映射为 `400`）返回 `204 No Content`；
  9. `POST /api/v1/units/move`：解析 `{ "unit_id", "target_dir" }`；先校验非空白 `unit_id` 与合法 `target_dir`（否则 `400`）；读取 `UnitRecord`（缺失 → `404`），分别评估源目录（`srcExists`, `srcDec`，带 `unit.Visibility`）与目标目录（`dstExists`, `dstDec`）；**`!srcExists || !srcDec.CanRead || !dstExists || !dstDec.CanRead` 一律返回通用 `404`**（确保即便 `IsLocalDevOwner` 移动至不存在/已归档目标目录亦严守 `404`！）；双侧存在且可读但 `!authz.CanMoveUnit(p, srcDec, dstDec)` 返回 `403`；若 `unit.Status == store.UnitStatusArchived` 返回 `409 conflict`；若 `srcDir == targetDir` 返回 `200 OK` 幂等空操作（零调用 `Mover`）；`Mover == nil` 返回 `503`；否则调用 `Mover.MoveUnit`（并将 TOCTOU 已归档错映射为 `409`）返回 `200`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，全部基于 `httptest.ResponseRecorder`）

`internal/server/dir_handlers_test.go`（含 `TestServerDirAuth_Adversarial`，顶部映射 Probe 1–5，零 TCP 监听）：

1. **Probe 1（鉴权 Fail-Closed、误配 Token 清零与视角切换防提权）**：
   - `!DevMode` 无 Token 返回 `401`；`DevMode` 下携带错误 `Authorization: Bearer wrong` **绝不回退 Owner，必返回 `401`**；
   - 误配携带 `IsLocalDevOwner: true` 的 `TokenEntry` 经 Bearer 鉴权后被强制清零 `IsLocalDevOwner == false`，既无法绕过 `authz` 亦无法借 `X-Nerv-Act-As-*` 冒充他人；
   - `DevMode + AllowViewpointSwitch` 下本机 Owner 携带 `X-Nerv-Act-As-Type: agent` + `X-Nerv-Act-As-ID: bot-1` 经 `/api/v1/whoami` 验证降权成功且 `IsLocalDevOwner == false`；
   - 合法 Bearer `Viewer` Token 携带 `X-Nerv-Act-As-ID: local-dev-owner` 尝试提权 → 验证被忽略，主体保持原 `Viewer`！
2. **Probe 2（零存在性泄露 `404` vs `403` 字节级一致性与单调收窄）**：
   - 夹具显式将根 `"/"` 与 `"/ops"` 置为 `VisibilityPublic`（确保 `/ops/ci` 的 `EffectiveVisibility == public`），并建立 `/ops/internal`（`internal`）、`/ops/internal/pub-child`（声明 `public` 但受父收窄为 `internal`）、`/personal/trading`（`internal` + `VaultFence: true`）与 `/sec/vault`（`private`）；
   - 未授权 `user` 访问 `/personal/trading`、`/sec/vault` 与真正不存在的 `/does/not/exist`：断言三者状态码均为 `404` 且响应体 **字节级完全一致**；
   - `GET /api/v1/directories` 对 `agent` 返回 `/ops/ci`（剔除其内部覆写为 `private` 的神经计数），且 `/ops/internal/pub-child` 因父收窄为 `internal` 不对 `agent` 可见；
   - 拥有 `/ops/ci` `Viewer` 权限的主体调用 `GET /api/v1/directories/grants`、`PATCH /api/v1/directories/settings` 与 `PUT /api/v1/directories/grants` 均返回 `403`（而非 `404`，零主体验证枚举泄露）。
3. **Probe 3（Agent 禁授 `owner`、目标/中间祖先 `VaultFence` 截断、已归档路径冲突与 `400` 校验）**：
   - `PUT /api/v1/directories/grants` 给 `agent` 授予 `owner`、非法 `role` 或空白 `principal_id` 返回 `400`；`DELETE /api/v1/directories/grants` 缺失/非法 `principal_type` 或 `principal_id` 返回 `400`；
   - `GET /api/v1/directories/grants` 覆盖两类 `VaultFence`：目标自身围栏（`/personal/trading` → `inherited == []`, `fenced_at == "/personal/trading"`）与**中间祖先围栏**（`/personal/trading/sub` → `inherited` 含 `/personal/trading` 授权而不含根 `"/"` 授权，`fenced_at == "/personal/trading"`）；
   - `POST /api/v1/directories` 覆盖空 `visibility` 默认 `internal`、非法 `visibility` 返回 `400`、`"/"`/`"/../bad"`/`"/a//b"` 返回 `400`、对活跃或**已归档**同路径重复创建均返回 `409`（零幽灵授权复活）。
4. **Probe 4（跨目录移动双边 `Owner`、`IsLocalDevOwner` 不存在目标 `404`、同目录幂等与已归档 `409`）**：
   - 仅拥源目录 `Owner` 但对目标目录为 `Viewer` 的用户调用 `POST /api/v1/units/move` → 返回 `403` 且 `fakeMover` 调用数为 `0`；
   - 对目标 `private` 目录无读权限的源目录 `Owner` 调用 `move` → 返回通用 `404`；**`IsLocalDevOwner` 移动至不存在/已归档 `target_dir` 同样返回 `404`**；
   - 双边 `Owner` 移动至同目录 `srcDir == targetDir` 返回 `200` 且零调用 `fakeMover`；跨目录移动 `ACTIVE` 单元成功返回 `200`；移动 `ARCHIVED` 单元返回 `409`。
5. **Probe 5（零 SQLite/零 `nib` 红线与全局门禁收口）**：
   - 断言 `internal/server` 非测试源码零导入 `database/sql`/`modernc.org/sqlite`/`internal/runtime/local`/`nib`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认全部单测 `< 30s` 全绿且三大 TLA+ 0s 跳过。
