# 分片 061：`internal/pluginhost` 外部插件宿主与 `nerv-provider-github` 独立包装

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[060-plugin-grpc-protocol-and-sdk.md](./060-plugin-grpc-protocol-and-sdk.md)、[../../pkg/plugin/conformance/suite.go](../../pkg/plugin/conformance/suite.go) 以及 [../../providers/github/provider.go](../../providers/github/provider.go)。
> **前置依赖**：Stage 9（`060` `pkg/plugin/rpc`）、Stage 5（`036` `pkg/plugin/conformance`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配；代码体量紧凑约 600–800 LOC）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片落地管理外部 `hashicorp/go-plugin` 子进程的宿主管家，并以 `nerv-provider-github` 作为首个真实全功能双工插件（含全部 6 个 `github` 原语 + `Reconcile` + `EchoGuard`）完成真实跨进程 gRPC 一致性验证：

1. **外部插件发现、拉起与安全环境隔离（`internal/pluginhost/host.go`）**：
   - 支持显式 `PluginSpec{Name, Path, Args}` 与目录扫描 `PluginDir`（如 `.nerv/plugins/nerv-provider-*`，跨平台兼容 Windows `.exe` 后缀；拒绝 `..` 路径穿越、目录项与符号链接逃逸）；
   - 通过 `goplugin.NewClient`（`AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC}`、`Managed: true`）拉起子进程；**严格最小化子进程环境变量**（仅透传系统必需键与显式白名单，严禁透传 `GITHUB_TOKEN`/`OPENAI_API_KEY` 等宿主机敏感 env！）；
2. **健康探测、并发安全崩溃重启与优雅回收（`internal/pluginhost/proxy.go`）**：
   - `managedProvider` 代理透明实现 `plugin.Provider`（并按元数据能力支持 `plugin.JudgeProvider`/`plugin.TaskProvider`），保留 `060` 跨进程哨兵错误包装（`spi.ErrNibRequired`、`context.Canceled`、`context.DeadlineExceeded`、`plugin.ErrSecretNotFound`）与基于缓存 `Schemas()` 的前置未知类型拦截；
   - 基于 `(generation uint64, closed bool)` 乐观代际 CAS 与锁外 `restartSem` 实现并发安全的有界退避重启，彻底杜绝重复重启竞态与 `Close(ctx)` 孤儿子进程泄露；**对在途 `Execute`/`RunTask` 崩溃永不自动重放**（仅恢复句柄供后续调用，将错误交回上层状态机走 `Unknown`/人工裁决！）；
3. **`nerv-provider-github` 独立 `go-plugin` 包装入口（`plugins/nerv-provider-github/main.go`）**：
   - 极薄入口仅调用 `rpc.Serve(github.NewProvider())`（100% 复用 `providers/github`，零业务代码复制）；
   - **按既有决策暂不剥离 `cmd/nerv` 内置 `providers/github`**（本分片不改 `cmd/`，为后续一键剥离做好完整验证）。

- **绝对禁止事项**：
  - **严禁**把 `nerv-provider-github` 放到 `cmd/` 目录下（`cmd/` 永远仅保留 `cmd/nerv` 唯一用户二进制，插件独立入口置于 `plugins/`）；
  - **严禁**在持锁期间调用任何带 `ctx` 的 gRPC/IO（100% 遵守 `no_ctx_call_under_lock`）；
  - **严禁**导入 `C`（CGo）或任何 `nib` 包。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `internal/pluginhost/host.go` | `pluginhost` | `HostConfig`/`PluginSpec`/`Host`（安全发现、最小环境变量拉起、`PluginPID` 与 `Close` 优雅回收） |
| Create | `internal/pluginhost/proxy.go` | `pluginhost` | `managedProvider` 代理（透明委托 `rpc.Client`、`HealthCheck` 与代际 CAS 锁外有界退避重启） |
| Create | `internal/pluginhost/host_test.go` | `pluginhost_test` | 真实子进程 `nerv-provider-github` `conformance`、`os.Args[0]` 辅助插件与 5 探针对抗矩阵 `TestPluginHost_Adversarial` |
| Create | `plugins/nerv-provider-github/main.go` | `main` | 极薄 `go-plugin` 子进程入口（`rpc.Serve(github.NewProvider())`） |

---

## 3. 保姆级实现细则

### 3.1 `internal/pluginhost/host.go`（发现、最小环境、PID 可观测与优雅停机）

- 核心签名：
  ```go
  type PluginSpec struct {
      Name string
      Path string
      Args []string
  }
  type HostConfig struct {
      PluginDir          string
      Plugins            []PluginSpec
      MaxRestarts        int           // 默认 3，<=0 取 3
      InitialBackoff     time.Duration // 默认 100ms
      MaxBackoff         time.Duration // 默认 5s
      StartupTimeout     time.Duration // 默认 10s
      HealthCheckTimeout time.Duration // 默认 3s
      ExtraAllowedEnv    []string      // 显式白名单透传键（默认空）
  }
  func NewHost(cfg HostConfig) (*Host, error)
  func (h *Host) Start(ctx context.Context) error
  func (h *Host) RegisterAll(reg *plugin.Registry) error
  func (h *Host) Health(ctx context.Context) map[string]error
  func (h *Host) PluginPID(name string) (int, bool)
  func (h *Host) Close(ctx context.Context) error
  ```
- **安全发现与最小环境变量**：
  - 扫描 `PluginDir` 时仅接受常规文件（经路径规范化 + `filepath.EvalSymlinks` 校验真实路径严格位于 `PluginDir` 之内，防 `..` 与符号链接逃逸），且文件名匹配 `nerv-provider-<name>`（Windows 允许 `.exe` 后缀）；重复插件名直接返回错误；
  - 启动子进程时显式构造 `cmd.Env = sanitizedEnv(os.Environ(), cfg.ExtraAllowedEnv)`：仅允许基础 OS 运行键（`PATH`, `PATHEXT`, `SYSTEMROOT`, `WINDIR`, `COMSPEC`, `TEMP`, `TMP`, `HOME`, `USERPROFILE`, `LANG`, `LC_ALL`, `TZ`）与 `ExtraAllowedEnv`，**绝不透传任意 `*_TOKEN` / `*_SECRET` / `*_KEY`**；
- **优雅停机与无僵尸进程**：
  - `Host.Close(ctx)` 在各 `managedProvider` 持锁标记 `closed = true` 并取出当前活跃 `gpClient`，释放锁后并发调用 `gpClient.Kill()` 并等待退出直至 `ctx.Done()`，重复调用幂等返回 `nil`。

### 3.2 `internal/pluginhost/proxy.go`（代际 CAS 锁外重启 + 零孤儿 + 绝不重放在途写）

- `managedProvider` 在短临界区 `mu sync.RWMutex` 下维护 `(generation uint64, closed bool, restarts int, gpClient *goplugin.Client, rpcClient *rpc.Client)`；
- **并发安全代际 CAS 重启协议（零锁内 I/O、零双重启、零 `Close` 孤儿）**：
  1. 业务调用先读锁拷贝 `(gen, gpClient, rpcClient)` 后立即释放读锁，在锁外发起 gRPC 调用；
  2. 若检测到 `gpClient.Exited()` 或 gRPC `codes.Unavailable`，调用 `restartIfCurrent(ctx, failedGen)`：
     - 先通过 `select { case p.restartSem <- struct{}{}: defer func() { <-p.restartSem }() case <-ctx.Done(): return ctx.Err() }` 串行化重启；
     - 短暂加锁复核：若 `p.closed` 返回 `ErrHostClosed`；若 `p.generation > failedGen`（其他并发协程已完成重启！）直接返回 `nil`；若 `p.restarts >= MaxRestarts` 返回 `ErrPluginRestartExhausted`；
     - 释放锁后执行有界指数退避与 `goplugin.NewClient` 握手；
     - 握手成功后再次短暂加锁复核 `p.closed`：**若期间已触发 `Host.Close`，立即在锁外调用 `newClient.Kill()` 彻底杜绝孤儿子进程泄露**；否则原子替换句柄并递增 `generation++`、`restarts++`；
- **副作用安全边界**：对在途失败的 `Execute`（无论 `idempotent`/`reconcilable`/`non_replayable`）与 `RunTask`，触发后台/同步句柄恢复供后续调用，**但绝不自动重放本次已发出的在途调用**，直接向上返回带哨兵包装的错误交由 `ReflexActor` 走 `Unknown`/对账/人工裁决。

### 3.3 `plugins/nerv-provider-github/main.go`

- 仅约 15 行代码：`func main() { rpc.Serve(github.NewProvider()) }`；
- 独立于 `cmd/nerv`，默认 `go build ./plugins/nerv-provider-github` 即产出零 CGo 静态插件二进制。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，真实子进程 + `httptest` 假 GitHub）

1. **`internal/pluginhost/host_test.go`（含 `TestPluginHost_Adversarial`）**：
   - 测试在 `sync.Once` 中将 `./plugins/nerv-provider-github` 编译至 `t.TempDir()`，另复用 `os.Args[0]` 测试辅助子进程（经 `PluginSpec` 启动）用于环境探测与精准中途崩溃注入，严禁访问真实公网；测试退避设为 `InitialBackoff: 10ms, MaxBackoff: 50ms` 严守 `15s` 单测预算；
   - **Probe 1（真实子进程全 6 原语 `conformance` + `ExecutionComplexOffload` 零请求 + 跨进程 `EchoGuard`）**：
     - 通过 `pluginhost.Host` 拉起 `nerv-provider-github` 注册进 `plugin.Registry`，对接纯 HTTP `httptest.NewServer` 假 GitHub（在 `ConfigJSON` 传入 `"base_url"`），为全部 **6 个** `github` Schema（`github_issue_comment`、`github_pr_state`、`github_checks_rollup`、`github_pr_review`、`github_comment_issue`、`github_merge_pr`）构造 `ProviderFixture` 运行 `conformance.RunProviderConformance` 全绿；
     - 额外断言：`ExecutionComplexOffload` 期间假 GitHub 服务端收到 **0 次** HTTP 请求且 `errors.Is(err, spi.ErrNibRequired)` 成立；显式执行跨进程 `Execute(github_comment_issue)` → `Poll(github_issue_comment)` 断言自身回声被抑制；
   - **Probe 2（PID 强杀崩溃重启 + 代际 CAS 防双重启 + 在途 `Execute` 绝不重放）**：
     - 用 `Host.PluginPID("github")` 强杀子进程并并发触发多路调用，断言仅重启 **1 次** 恢复 `Health` 与 `Poll`；持续击杀超 `MaxRestarts` 返回 `ErrPluginRestartExhausted`；
     - 用 `os.Args[0]` 辅助插件在 `Execute` 收到 1 次后端请求后自杀，断言调用方收到错误且后端请求计数 `== 1`（零自动重放！）；
   - **Probe 3（真实子进程环境变量剥离 + 路径/符号链接逃逸拦截）**：
     - 宿主设置 `GITHUB_TOKEN=super-secret-leak-test`，通过 `os.Args[0]` 辅助插件实测子进程内 `os.Getenv("GITHUB_TOKEN") == ""`；
     - 表驱动单测覆盖 `..` 穿越、目录项与非法文件名拦截；真实文件系统符号链接逃逸测试在 Windows 无特权报错时仅跳过 symlink 子用例而无条件验收其余路径守卫；
   - **Probe 4（并发调用与 `Host.Close` 竞态 + 重启中关闭零孤儿进程）**：
     - `-race` 下并发发起多路 `Poll`/`Health`/崩溃重启并同时调用 `Host.Close(ctx)`，断言零数据竞争、全部子进程均已退出无孤儿残留；
   - **Probe 5（零 `cmd/` 污染、零 CGo / 零 `nib` 与全局门禁收口）**：
     - 验证 `cmd/` 仍仅包含 `cmd/nerv`，执行 `go run ./scripts/check-go-quality.go` 确认 `no_ctx_call_under_lock`、零 CGo/零 `nib`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
