# 分片 042：`internal/server` 权限裁剪 `/api/v1/ws` 脉冲流、HTTP 装配与 `nerv server --listen`

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §5.1、[../stage4/032-cli-watch-and-dev-server.md](../stage4/032-cli-watch-and-dev-server.md)、[040-server-auth-and-directory-rest-api.md](./040-server-auth-and-directory-rest-api.md) 以及 [041-server-observability-and-triage-rest-api.md](./041-server-observability-and-triage-rest-api.md)。
> **前置依赖**：Stage 4（`032` `internal/cli/server.go`）、Stage 6（`040`、`041`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片完成后端控制面的最终装配与实时脉冲推送，并将 HTTP/WS 控制面无缝接入全仓唯一二进制 `cmd/nerv` 的 `nerv server --dev --listen`（**100% 纯 Go 零 CGo、零 SQLite 导入、零 `nib` 导入**，且保持不传 `--listen` 时 100% 兼容 Stage 4/5 无头模式）：

1. **权限实时裁剪 `/api/v1/ws` 脉冲广播中心（`internal/server/ws_hub.go`）**：
   - 引入纯 Go、`context.Context` 原生的 `github.com/coder/websocket`；
   - 升级握手支持标准 `Authorization: Bearer` 与浏览器 WS 所需的 `?token=`（同样强制 `IsLocalDevOwner = false` + 常量时间比对），以及 `--dev` 视角切换 `?act_as_type=&act_as_id=`；严格校验 `Origin` 防跨站 WebSocket 劫持（CSWSH，绝不使用 `"*"` 通配！）；
   - **`Publish` 逐事件实时鉴权裁剪**：每次推送按当前 `Store` 最新目录与授权状态为各订阅者评估 `resolveDirAccess`，`!exists || !dec.CanRead` 绝不下发（会话中途收紧 `private`/`VaultFence` 或撤销授权即刻生效零泄漏！）；每个连接采用有界队列（容量 `64`），满队非阻塞驱逐慢客户端，绝不拖垮引擎。
2. **HTTP/WS 装配与 SPA 静态托管壳（`internal/server/server.go`）**：
   - 装配 `040` 目录路由、`041` 观测/裁决路由、`/api/v1/ws` 与可选 `StaticFS fs.FS`（为 `043` `go:embed` 预留）：所有 `/api/*` 路由强制走 `AuthMiddleware` 且未命中返回 JSON `404`（绝不泄漏 HTML！）；静态资源与 SPA `index.html` 回退对浏览器开放加载（确保非 `--dev` 模式能打开前端壳并输入 Bearer Token）。
3. **`nerv server --dev --listen` 挂载与防公网误暴露门禁（`internal/cli/server.go`）**：
   - 增量新增 `--listen`（默认 `""` 保持无头兼容）、`--api-token`（`token:type:id` 格式）与 `--allow-remote-dev`（默认 `false`）；
   - **非回环 Fail-Closed 门禁**：`--dev` 模式下若 `--listen` 绑定非回环地址（非 `127.0.0.1`/`localhost`/`::1`）且未显式开启 `--allow-remote-dev`，直接返回退出码 `2` 拒绝启动（防本机免登 `Owner` 意外暴露到局域网/公网！）；
   - 优雅停机严格按序：`srv.Shutdown(shutdownCtx)` → `wsHub.Close()` → `eng.Stop` → `collectors.Close` → `st.Close()`。

- **绝对禁止事项**：
  - **严禁**在 `WSHub.Publish` 或写帧期间持有 `mu` 锁调用任何 `ctx`/`Store`/网络 I/O（严守 `no_ctx_call_under_lock`）；
  - **严禁**在 WebSocket `AcceptOptions.OriginPatterns` 中配置 `"*"`；
  - **严禁**将 `internal/server/server.go` 与 `internal/webui` 硬耦合（通过 `StaticFS fs.FS` 注入解耦，本分片零前端文件）。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `go.mod` | — | 新增纯 Go 依赖 `github.com/coder/websocket` |
| Modify | `go.sum` | — | 同步更新 `github.com/coder/websocket` 依赖校验和 |
| Create | `internal/server/ws_hub.go` | `server` | `PulseEvent`、`WSHub`（WS 鉴权/Origin 校验、有界队列慢客户端驱逐、逐事件实时权限裁剪广播与 `Close`） |
| Create | `internal/server/server.go` | `server` | `ServerConfig`、`Server`（`/api/*` 鉴权隔离 + SPA `StaticFS` 托管 + `Start`/`Addr`/`Shutdown`） |
| Create | `internal/server/server_test.go` | `server_test` | 基于 `httptest.NewServer` 的实时 WS 权限裁剪/慢客户端驱逐/SPA 路由与 5 探针对抗矩阵 `TestServerWSAndLifecycle_Adversarial` |
| Modify | `internal/cli/server.go` | `cli` | `nerv server` 增量支持 `--listen`/`--api-token`/`--allow-remote-dev`、非回环 `--dev` 门禁与优雅停机挂载 |

---

## 3. 保姆级实现细则

### 3.1 `internal/server/ws_hub.go`（逐事件实时权限裁剪 + 慢客户端隔离）

- 冻结事件载荷：
  ```go
  type PulseEvent struct {
      Seq         uint64           `json:"seq"`
      Kind        string           `json:"kind"` // "signal_ingested"|"gate_updated"|"timeout_changed"|"reflex_changed"|"cooldown_suppressed"|"unit_retired"|"directory_changed"|"action_triaged"
      UnitID      string           `json:"unit_id,omitempty"`
      DirPath     string           `json:"dir_path"`
      UnitVis     store.Visibility `json:"-"` // 仅供服务端裁剪，绝不序列化下发
      ResourceKey string           `json:"resource_key,omitempty"`
      Summary     string           `json:"summary"`
      Timestamp   time.Time        `json:"timestamp"`
  }
  ```
- **WS 握手鉴权与 Origin 防护（`HandleWS(w, r)`）**：
  1. 复用 `AuthMiddleware` 的主体解析逻辑，额外允许在**未携带 `Authorization` 头**时检查 `r.URL.Query().Has("token")`：只要携带 `?token` 参数（哪怕空串或错值），必须经跳过非法 `TokenEntry` + 常量时间比对验证，**未命中一律返回 `401 unauthorized`，绝不回退 `--dev` `Owner`**，命中后强制 `IsLocalDevOwner = false`；若携带非法 `Authorization` 头亦直接 `401`（绝不回退 `?token=` 或 `--dev`）；`DevMode && AllowViewpointSwitch && p.IsLocalDevOwner` 时支持 query `act_as_type` + `act_as_id` 降权（对齐 `040` §3.1 第 4 步：缺半边或非法类型返回 `400 invalid_argument`；`!p.IsLocalDevOwner` 时直接忽略）；
  2. `websocket.Accept(w, r, &websocket.AcceptOptions{ OriginPatterns: originPatterns })`：非 `--dev` 仅允许同源（`OriginPatterns: nil`）；`--dev` 仅放行 `localhost:*`、`127.0.0.1:*`、`[::1]:*`（兼容 Vite 开发代理，绝不放行 `"*"`！）；
  3. 为每个订阅者创建 `ch := make(chan PulseEvent, 64)`、`evicted atomic.Bool`、`evictOnce sync.Once` 与独立取消 `subCtx, subCancel`；启动读泵（消费客户端心跳/关闭帧，检测断连）与写泵（从 `ch` 取事件以 `5s` 单帧超时写入 JSON）。
- **`Publish(ctx context.Context, ev PulseEvent)`（锁外鉴权 + 零 panic 非阻塞驱逐）**：
  1. 若 hub 已 `Close()` 直接空操作返回；前置校验 `strings.TrimSpace(ev.DirPath) != ""` 并经 `store.NormalizeDirPath(ev.DirPath)` 规范化（空或非法 `DirPath` 直接 Fail-Closed 丢弃不广播！）；
  2. 锁内递增 `seq` 赋予 `ev.Seq`，浅拷贝当前订阅者快照切片 `subs` 后**立即解锁**；
  3. 锁外遍历 `subs`：调用 `resolveDirAccess(ctx, h.store, sub.principal, normDir, ev.UnitVis)`，若 `err != nil || !exists || !dec.CanRead` 直接跳过；否则尝试 `select { case sub.ch <- ev: default: sub.evict() }`：
     - **严禁 `close(sub.ch)`**（防并发 `Publish` 触发 `send on closed channel` panic！）；
     - `sub.evict()` 由 `evictOnce.Do` 保护且**零网络 I/O**（仅置 `evicted.Store(true)` 并调用 `subCancel()`）；
     - **写泵独占 `conn.Close(...)`**：收到 `<-subCtx.Done()` 后，若 `evicted.Load()` 为 `true` 以 `websocket.StatusPolicyViolation` 关闭，否则以 `websocket.StatusGoingAway` 关闭，随后从 hub 注销并 `wg.Done()`；
  4. `Close()`：幂等标记关闭，取消全部活跃订阅者 `subCancel` 并等待读写泵 `wg.Wait()` 干净退出（零 goroutine 泄漏）。

### 3.2 `internal/server/server.go`（`/api/*` 鉴权隔离 + SPA 回退）

- `ServerConfig`：`ListenAddr string`、`Auth AuthConfig`、`Store store.Store`（必填）、`Observer RuntimeObserver`（可选，nil 时观测路由返回 `503`）、`Mover UnitMover`（可选）、`DBDriver string`、`StaticFS fs.FS`（可选）、`Now func() time.Time`；
- 路由隔离规则：
  1. 构造 `apiMux := http.NewServeMux()` 注册 `DirHandler`、`ObserveHandler` 及兜底 `apiMux.HandleFunc("/api/", func(w, r) { WriteNotFound(w) })`，整棵 `apiMux` 经 `AuthMiddleware(cfg.Auth)` 包裹；
  2. 顶层 `rootMux := http.NewServeMux()`：
     - `rootMux.Handle("GET /api/v1/ws", http.HandlerFunc(hub.HandleWS))`（自行完成 Header/Query 鉴权与 `Accept`）；
     - `rootMux.Handle("/api", authedAPIMux)` 与 `rootMux.Handle("/api/", authedAPIMux)`（彻底封堵无尾斜杠 `/api` 误落入 SPA！）；
     - `rootMux.Handle("/", spaHandler(cfg.StaticFS))`：若 `StaticFS == nil` 返回 `404`；若非 `nil`，先经 `clean := path.Clean("/" + r.URL.Path)` 并提取相对路径经 `fs.ValidPath` 校验（严防 `/../etc/passwd` 穿越）；命中非目录真实文件时直接 `http.ServeContent`；若请求 `/`、`/index.html` 或未命中且不含扩展名的前端路由，直接经 `fs.ReadFile(staticFS, "index.html")` 写回 `200 text/html; charset=utf-8`（**绝不将回退路径重写为 `/index.html` 交由 `http.FileServer` 引发 301 重定向死循环！**）；
  3. `http.Server` 配置 `ReadHeaderTimeout: 10 * time.Second`、`IdleTimeout: 60 * time.Second`（不设全局 `WriteTimeout` 以免误杀长连 WS）；
  4. 暴露 `Hub() *WSHub`、`Start(ctx) error`（**同步执行 `net.Listen("tcp", cfg.ListenAddr)`** 绑定真实端口后再在后台协程运行 `httpSrv.Serve(ln)`，确保 `Start` 返回 `nil` 后 `srv.Addr()` 立即可读真实 `host:port`！）、`Addr() string` 与 `Shutdown(ctx) error`。

### 3.3 `internal/cli/server.go` 增量挂载

- 新增标志：
  - `--listen`（string，默认 `""`；为空时 100% 沿用 `032` 无头运行模式）；
  - `--api-token`（`StringSlice`，按 `strings.SplitN(raw, ":", 3)` 解析为 `token:type:id`，要求 `token != ""`、`type` 为 `user`/`agent`、`strings.TrimSpace(id) != ""`，违例返回退出码 `2`）；
  - `--allow-remote-dev`（bool，默认 `false`）；
- **非回环 `--dev` 门禁**：当 `--listen != ""` 时用 `net.SplitHostPort` 校验 `host` 与非空 `port` 合法性（非法或空端口如 `127.0.0.1:` 返回退出码 `2`）；若 `--dev && !--allow-remote-dev`，检查 `host` 必须为 `127.0.0.1`、`localhost` 或 `::1`（否则向 stderr 输出明确安全提示并返回退出码 `2`！）；
- 完整装配 `server.New(server.ServerConfig{ ListenAddr: listenAddr, Store: st, Observer: eng, Mover: watchMgr, DBDriver: driver, Auth: server.AuthConfig{ DevMode: devMode, AllowViewpointSwitch: devMode, Tokens: tokens }, Now: opts.Now })`；
- `srv.Start(ctx)` 成功后立即向 `cmd.OutOrStdout()` 输出确定性就绪行：`fmt.Fprintf(cmd.OutOrStdout(), "listening on http://%s\n", srv.Addr())`（便于运维与 `:0` 端口测试发现真实端口！），并将 `watch`/`engine` 退役事件回调桥接至 `srv.Hub().Publish(...)`；`ctx.Done()` 时在 `10s` `shutdownCtx` 内先关 `srv.Shutdown` + `srv.Hub().Close()`，再按 `032` 顺序关闭 `eng.Stop` → `collectors.Close` → `st.Close()`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/server/server_test.go`（含 `TestServerWSAndLifecycle_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（WS 权限实时裁剪与会话中途收紧生效）**：
   - 使用 `httptest.NewServer` 挂载 `server.New(...)` + `MemStore`；
   - 建立 `/ops/ci`（`public`）与 `/sec/vault`（`private`）；以 `agent` 身份连接 `/api/v1/ws?token=...` 并以 `--dev` `Owner` 连接另一条 WS；
   - 连续 `Publish` 两条脉冲（分别属于 `/ops/ci` 与 `/sec/vault`）：断言 `Owner` 收到 2 条，**`agent` 仅收到 `/ops/ci` 的 1 条，绝不收到 `/sec/vault`**；
   - 会话运行中途通过 `PATCH /api/v1/directories/settings?path=/ops/ci` 将 `/ops/ci` 收紧为 `private` → 再次 `Publish` `/ops/ci` 脉冲 → **断言该 `agent` 立即不再收到新脉冲（零会话滞后泄漏！）**。
2. **Probe 2（WS 鉴权 Fail-Closed、视角切换与 CSWSH Origin 拦截）**：
   - `!DevMode` 无 Token 升级 `/api/v1/ws` 返回 `401`；`DevMode` 携带错误 `Authorization: Bearer bad` 即使带合法 `?token=` 也返回 `401`；**`DevMode` 无 `Authorization` 头但携带 `?token=bad` 或 `?token=` 亦必返回 `401`（绝不回退 `Owner`！）**；
   - 携带跨站 `Origin: https://evil.example` 连接 `/api/v1/ws` 被拒绝握手（返回 `403`）；
   - `DevMode` 携带 `?act_as_type=agent&act_as_id=bot-1` 连接后验证收到事件按 `bot-1` 权限裁剪。
3. **Probe 3（慢客户端有界驱逐不阻塞快客户端）**：
   - 构造 1 个停止读取的慢 WS 连接与 1 个正常读取的快 WS 连接，快速连续 `Publish` 128 条脉冲 → 断言 `Publish` 在 `< 200ms` 内无阻塞完成、快客户端完整收到脉冲、慢客户端被驱逐断开且无 goroutine 泄漏。
4. **Probe 4（`/api/*` 鉴权隔离 vs SPA 静态托管回退）**：
   - 注入内存 `fstest.MapFS{"index.html": ..., "assets/app.js": ...}` 且 `DevMode: false`：
     - `GET /` 与 `GET /topology/unit-1`（无扩展名 SPA 路由）无需 Token 返回 `200` + `index.html`；`GET /assets/app.js` 返回 `200`；
     - `GET /api/v1/nonexistent` 无 Token 返回 `401`，带合法 Token 返回 JSON `404`（绝不返回 `index.html`！）。
5. **Probe 5（`nerv server --dev --listen` 非回环拦截、无头兼容与优雅停机 + 质检收口）**：
   - 通过 `cli.Execute` 验证 `--dev --listen 0.0.0.0:18080` 未带 `--allow-remote-dev` 返回退出码 `2`；
   - `--dev --listen 127.0.0.1:0` 正常启动并响应 `/api/v1/whoami`，取消 `ctx` 后 `< 2s` 优雅退出返回 `0`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、零 CGo、零 SQLite 导入、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
