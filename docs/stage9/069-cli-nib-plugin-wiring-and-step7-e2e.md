# 分片 069：`cmd/nerv` 终态装配、`nib` Ingress 与 Step 7 里程碑全链路 E2E 验收

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3 & §6.2、[../../internal/server/server.go](../../internal/server/server.go)、[../../internal/cli/server.go](../../internal/cli/server.go) 以及 [061](./061-plugin-host-and-github-wrapper.md)–[068](./068-postgres-store-adapter-and-factory.md)。
> **前置依赖**：Stage 9（`061` `pluginhost`、`062` `nerv-provider-laya`、`063` `task` 接线、`064`–`066` `adapters/nib` & `providers/nib` & `eval`、`067`–`068` DB Migration & Postgres）。
> **工作量预算**：`C=3, B=4, L=1 (server.go 挂载点), S=4, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片完成 Stage 9 暨七步路线图 **Step 7 最终里程碑** 的全部装配与端到端收官验收，同时零妥协守护 `cmd/nerv` 唯一纯 Go 二进制、`--dev` 无 `nib` 单二进制开箱即用、`depguard` 核心零 `nib` 导入与四大 TLA+ 0s 跳过红线：

1. **受控 `nib` 信号 Ingress 端点（`internal/server/{nib_ingress.go,server.go}`）**：
   - 定义零 `nib` 导入的窄接口 `NibIngressHandler` 与导出哨兵错误 `ErrNibIngressUnauthorized` / `ErrNibIngressInvalid`；
   - **关键路由位置**：`POST /api/v1/nib/ingress/{collector_id}` **必须直接注册在 `Server.buildRootMux()` 的 `rootMux` 上**（与 `GET /api/v1/ws` 并列，绕过面向人类/控制面的 `AuthMiddleware`），完全依赖每采集器独立的高熵作用域 Bearer Token 常量时间校验！
2. **`cmd/nerv` 统一装配（`internal/cli/{root.go,server.go}`）**：
   - `DefaultProviderRegistry()` 增量注册 `nibprovider.NewProvider()`（保留既有内置 `github`/`sofa`/`typesafe`/`erya`/`r42`，暂不剥离内置 `github`）；
   - 泛化 `internal/cli/server.go` 的 **`buildJudgeBindings` 与 `matchJudgeProvider`**（而非仅 `ResolveJudge`），使其通过 `l.providers.Get(providerName)` 识别任意实现 `plugin.JudgeProvider` 的外部插件（如 `laya`）；
   - `nerv server` 增量支持 4 个可选标志：`--plugin-dir`、`--nib-url`、`--nib-token-ref`、`--nib-ingress-url`；当 `--nib-url != ""` 时隐式开启 `NibEnabled = cfg.nib || cfg.nibURL != ""`（通过 `[NERV007]` 编译），并将 `serverComponents`/`serverRuntime` 字段宽化为 `spi.CollectorHost`/`spi.ActionRunner`/`spi.TaskRunner`/`spi.BlobStore`（停机时同步回收 `localCollectors` 与 `pluginhost.Host`）；
3. **Step 7 里程碑全链路 E2E 与故障注入验收（`internal/cli/step7_e2e_test.go`）**：
   - 跑通真实 `go-plugin` 子进程（`nerv-provider-laya` 夹具后端崩溃恢复）、假 `nib` Server 断网/杀容器故障注入（`non_replayable` 零重放进人工裁决）、`nib_go_eval`/`nib_rust_eval` 缓存命中与离线运行、`nerv db migrate` 一次性建库升级及全仓门禁收口。

- **绝对禁止事项**：
  - **严禁**把 `POST /api/v1/nib/ingress/{collector_id}` 挂到受 `AuthMiddleware` 包裹的 `apiMux` 上；
  - **严禁**在 `internal/server/` 或 `internal/cli/` 直接导入 `github.com/lonegunmanb/sofa/nib` 或 `github.com/lonegunmanb/nib`；
  - **严禁**在 `cmd/` 下新增除 `cmd/nerv` 外的第二个二进制或引入 CGo；
  - **严禁**破坏既有 `--dev` 无 `nib` 无外部插件的单二进制开箱启动体验。

---

## 2. 精确文件清单（共 5 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `internal/server/nib_ingress.go` | `server` | `NibIngressHandler`、`ErrNibIngressUnauthorized`/`ErrNibIngressInvalid` 与 `POST /api/v1/nib/ingress/{collector_id}` |
| Modify | `internal/server/server.go` | `server` | `ServerConfig` 增量可选 `NibIngress`，在 `buildRootMux()` 的 `rootMux` 注册 `POST /api/v1/nib/ingress/{collector_id}` |
| Modify | `internal/cli/root.go` | `cli` | `DefaultProviderRegistry()` 增量注册 `nibprovider.NewProvider()` |
| Modify | `internal/cli/server.go` | `cli` | 泛化 `buildJudgeBindings`/`matchJudgeProvider`，新增 4 个标志并装配 `pluginhost`、可选 `adapters/nib` 与错误翻译桥 |
| Create | `internal/cli/step7_e2e_test.go` | `cli_test` | Step 7 里程碑全链路 E2E 与 5 探针对抗矩阵 `TestStep7CLI_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/server/nib_ingress.go` 与 `server.go`（`rootMux` 挂载 + 类型安全错误分类）

```go
var (
    ErrNibIngressUnauthorized = errors.New("server: nib ingress unauthorized")
    ErrNibIngressInvalid      = errors.New("server: nib ingress invalid batch")
)

type NibIngressHandler interface {
    HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error
}
```
- `Server.buildRootMux()` 将 `POST /api/v1/nib/ingress/{collector_id}` 直接注册至 **`rootMux`**（与 `GET /api/v1/ws` 并列，不经 `AuthMiddleware`）；
- 处理器逻辑：
  - 前置检查 `NibIngress == nil` → `503 Service Unavailable`；
  - `http.MaxBytesReader(w, r.Body, 4<<20)` 限制批次大小（4 MiB）；
  - 提取 `Authorization: Bearer <token>`（缺失返回 `401 Unauthorized`）；
  - 解码 `{ "events": [ ... ] }` JSON 载荷（畸形或空 `collector_id` 返回 `400 Bad Request`）；
  - 调用 `NibIngress.HandleIngressBatch(r.Context(), collectorID, token, payload.Events)`：`errors.Is(err, ErrNibIngressUnauthorized)` → `401`、`errors.Is(err, ErrNibIngressInvalid)` → `400`、其余持久化/下游错 → `502`（采集器绝不推进游标），全部成功返回 `200 OK`。

### 3.2 `internal/cli/server.go`（泛化 `buildJudgeBindings`、`pluginhost` 与 `adapters/nib` 装配）

- **泛化外部 `JudgeProvider` 绑定**：
  - 修改 `matchJudgeProvider` 与 `buildJudgeBindings`：保留既有 `typesafe` 路径，同时对任意非 `typesafe` 名称通过 `l.providers.Get(providerName)` 查找并断言 `jp, ok := p.(plugin.JudgeProvider)`，调用 `jp.NewJudgeEvaluator(cfgJSON, deps)` 获取 `(eval, trust, host, err)`（支持 `laya` 等全部外部 `go-plugin` 裁判！）；
- **外部插件宿主装配**：当 `--plugin-dir != ""` 时启动 `pluginhost.NewHost(pluginhost.HostConfig{PluginDir: pluginDir})` → `host.Start(ctx)` → `host.RegisterAll(providers)`；在停机路径调用 `host.Close(shutdownCtx)` 零僵尸回收；
- **可选 `adapters/nib` 装配**：
  - `NibEnabled = cfg.nib || strings.TrimSpace(cfg.nibURL) != ""`；
  - 将 `serverComponents`/`serverRuntime` 的 `collectors`/`runner`/`blobs` 宽化为 `spi.CollectorHost`/`spi.ActionRunner`/`spi.BlobStore` 并增加 `tasks spi.TaskRunner`（保留 `localCollectors` 引用确保停机时干净关闭）；
  - 当 `--nib-url == ""`：保持既有 `localCollectors`/`localRunner`/`localBlobs` 与 `local.NewLocalTaskRunner()`（Fail-Closed）；
  - 当 `--nib-url != ""`：按需解析 `--nib-token-ref`，构造 `nibAdp, err := nibadapter.New(nibadapter.Config{BaseURL: nibURL, BearerToken: token, IngressURL: ingressURL, LocalCollectors: localCollectors, LocalActions: localRunner, EvalCacheStore: st})`，装配至 `EngineConfig.{Collectors, Runner, Tasks, Blobs}`，并通过极薄的 `nibIngressBridge` 将 `nibadapter.ErrIngressUnauthorized`/`ErrIngressInvalid` 翻译为 `server.ErrNibIngressUnauthorized`/`ErrNibIngressInvalid` 注入 `ServerConfig.NibIngress`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零公网请求）

1. **`internal/cli/step7_e2e_test.go`（含 `TestStep7CLI_Adversarial`，Probe 1–5）**：
   - **Probe 1（真实 `go-plugin` 子进程 `nerv-provider-laya` 接入 `nerv server` + 崩溃自愈）**：
     - 在独立子模块目录 `cmd.Dir = filepath.Join(repoRoot, "plugins", "nerv-provider-laya")` 下执行 `go build` 产出 `nerv-provider-laya`（Windows 加 `.exe`）放入临时 `--plugin-dir`，启动 `nerv server --dev --listen 127.0.0.1:0 --plugin-dir ...`，投递包含 `judge "laya_choice"`（`backend: "fixture"`）的 `private` 目录单元（验证 `EndpointLocal` 放行零隐私阻断！）并跑通分诊闭环；
     - 强杀 `laya` 子进程后验证 `pluginhost` 自动拉起恢复，停机零僵尸残留；
   - **Probe 2（假 `nib` Server + Worker 断网/杀容器故障注入 + `rootMux` Ingress 200-OK 游标）**：
     - 启动 `httptest.NewServer` 假 `nib` Server + `nerv server --dev --listen 127.0.0.1:0 --nib-url ...`（验证 `--nib-url` 隐式开启 `NibEnabled` 通过 `[NERV007]`！）；
     - 触发 `reflex "nib_run_task"`（默认 `manual`），假 `nib` 模拟 Worker 失联返回 `LOST`/`WAITING_HUMAN` → 断言提交载荷含 `requeue_on_worker_loss == false`、`ReflexActor` 停于人工裁决且假 `nib` **零重复提交**；人工裁决通过后对账收敛；
     - 经真实 HTTP `POST /api/v1/nib/ingress/{collector_id}` 验证不带控制面 Session 时错误 Token 返回 `401`、畸形批次返回 `400`、合法作用域 Token 返回 `200 OK` 并触发下游引擎；
   - **Probe 3（`nib_go_eval` `go.mod` & `nib_rust_eval` `Cargo.toml` 缓存编译/离线运行 + 无 `nib` Fail-Closed）**：
     - 在 `--dev --listen 127.0.0.1:0 --nib-url` 模式下运行含 `task "nib_rust_eval"`（带 `cargo_toml`）的单元，连续触发 2 次事件断言假 `nib` 收到 **1 次** `phase=="compile"` 与 **2 次** `phase=="run"`（均含 `network=="none"`、`offline==true`、`frozen==true`），且 `self.result` 精准驱动下游 `reflex`；
     - 在无 `--nib-url`（`--dev`）模式下触发同一单元断言 `TaskStatusDenied` 且下游零误触发；
   - **Probe 4（`nerv db status` → `nerv db migrate` 一次性初始化升级 → `nerv server --dev` 启动闭环）**：
     - 在全新 `--state-dir` 先跑 `nerv db status --json`（`initialized: false`）→ `nerv db migrate --json`（`v0 -> v2`）→ 启动 `nerv server --dev` 正常就绪并响应健康检查；
   - **Probe 5（单测内 `cmd/` 唯一入口快速断言 + 外层 CLI 全局门禁收口）**：
     - 单测内快速通过 `os.ReadDir(filepath.Join(repoRoot, "cmd"))` 断言 `cmd/` 仅有 `cmd/nerv` 唯一入口（严守 `15s` `slowtest` 预算，绝不在 `go test` 内递归 `exec` 门禁！）；
     - 外层 CLI 验收命令执行 `CGO_ENABLED=0 go build ./cmd/nerv` 与 `go run ./scripts/check-go-quality.go --full`，确认 `depguard`（`no_cgo` & `no_nib_in_core`）、`no_ctx_call_under_lock`、**四大 TLA+ 证明（`Gate`/`Timeout`/`Reflex`/`Neuron`）均 0s 缓存跳过** 与全仓单测 `< 30s` 全绿通过（**七步路线图 Step 7 圆满收官！**）。
