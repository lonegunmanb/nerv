# 分片 066：一等只读代码评估 `task`：`nib_go_eval`（`go.mod`）与 `nib_rust_eval`（`Cargo.toml`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §6.2（Step 7）、[063-spi-task-and-engine-task-wiring.md](./063-spi-task-and-engine-task-wiring.md)、[064-adapters-nib-collector-action-blob.md](./064-adapters-nib-collector-action-blob.md) 与 [065-provider-nib-introspection-and-escape-hatch.md](./065-provider-nib-introspection-and-escape-hatch.md)。
> **前置依赖**：Stage 9（`063` `task` SPI、`064` `adapters/nib/`、`065` `providers/nib/`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片落地用户核心自定义计算原语——一等沙箱只读代码评估 `task`：**`nib_go_eval`**（支持声明 `go_mod`/`go_sum`）与 **`nib_rust_eval`**（支持声明 `cargo_toml`/`cargo_lock`），**100% 卸载至 `nib` 沙箱执行**，保持 `nerv` 本地零 `go`/`rustc` 编译器依赖、零本地子进程执行与零核心 `nib` 导入：

1. **强类型 `nib_go_eval` 与 `nib_rust_eval` Schema（`providers/nib/code_eval.go` + `provider.go`）**：
   - 在 `providers/nib`（仍 0 行 `sofa/nib` 或 `adapters/nib` 导入！）增量注册 `task "nib_go_eval"` 与 `task "nib_rust_eval"`，均强制声明 `ExecutionComplexOffload`、`MaxTimeout: 120s` 与精确锁定 `toolchain_version`（禁用浮动 `"latest"`）；
   - 提供 `ParseCodeEvalSpec(taskType string, payloadJSON []byte) (CodeEvalSpec, error)` 自动由 `taskType` 派生 `Lang`（`"nib_go_eval"`→`"go"`、`"nib_rust_eval"`→`"rust"`），拒绝反向错配；
2. **确定性编译产物缓存键与 `ctx` 可取消 Singleflight 防惊群（`adapters/nib/{client.go,eval_cache.go}`）**：
   - `adapters/nib/eval_cache.go` 直接导入 `providers/nib`（`nibprovider`）复用 `CodeEvalSpec`/`ParseCodeEvalSpec`/`ComputeBuildCacheKey` 作为唯一真相源（符合 `depguard` 单向依赖，零重复哈希实现）；
   - 统一缓存键公式：`BuildCacheKey = sha256(canonicalJSON{Lang, CodeSHA256, ManifestSHA256, LockSHA256, TargetTriple, ToolchainVersion, Profile})`；任意源码、`go.mod`/`go.sum`、`Cargo.toml`/`Cargo.lock` 或工具链版本变化均自动失效缓存；
   - 基于通道（`done chan struct{}`）的 `ctx` 可取消 Singleflight 保证同一版本代码被并发触发时仅提交 **1 次** `nib` 编译任务，等待者可随 `ctx.Done()` 及时退出且 `defer` 清理异常安全；经 `Config.EvalCacheStore` 支持持久化缓存索引实现冷重启零重编；
3. **编译预热与运行期严格断网分离（`adapters/nib/{eval_cache.go,runner.go}`）**：
   - **编译阶段（`Adapter.PrewarmCodeEval` 或缓存未命中触发）**：向 `nib` 提交每次尝试唯一 `TaskID` 的构建任务（`Kind: "nerv.eval.build"`，确保瞬时编译失败重试不被幂等去重卡死），挂载受控内部代理与共享 `GOMODCACHE` / `CARGO_HOME` + `sccache` 缓存提示并校验 `go.sum` / `Cargo.lock`；
   - **运行阶段（每次实时事件）**：向 `nib` 提交严格**断网只读**执行任务（`Kind: "nerv.task"`、`Tolerations: ["dedicated:nerv"]`、载荷强制声明 `network = "none"`、`offline = true`、`frozen = true`、`read_only_fs = true`、`Timeout <= 120s`），经 JSON 输入/输出契约返回结构化结果。

- **绝对禁止事项**：
  - **严禁**在 `nerv` 本地进程调用 `os/exec` 运行 `go`、`cargo`、`rustc` 或任何编译产物；
  - **严禁**在运行阶段（`nerv.task`）允许沙箱联网拉取 `proxy.golang.org` 或 `crates.io`；
  - **严禁**在 `providers/nib/` 导入 `sofa/nib`、`nib` 或 `adapters/nib`。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `providers/nib/code_eval.go` | `nibprovider` | `CodeEvalSpec`、`ParseCodeEvalSpec`、`nib_go_eval`/`nib_rust_eval` Schema 与 `ComputeBuildCacheKey` |
| Modify | `providers/nib/provider.go` | `nibprovider` | 在 `Schemas()` 注册 `nib_go_eval` 与 `nib_rust_eval`（保持既有 4 原语 100% 兼容） |
| Create | `providers/nib/code_eval_test.go` | `nibprovider_test` | `go.mod`/`Cargo.toml` 校验、浮动工具链拦截、`BuildCacheKey` 确定性与零 `nib` 导入测试 |
| Modify | `adapters/nib/client.go` | `nibadapter` | `Config` 增量增加可选 `EvalCacheStore store.Store`，在 `New(cfg)` 中初始化 `Adapter.evalCache` |
| Create | `adapters/nib/eval_cache.go` | `nibadapter` | `EvalArtifactCache`（通道 Singleflight + 可选 `store.Store`）、`Adapter.PrewarmCodeEval` 与编译/离线运行构造 |
| Modify | `adapters/nib/runner.go` | `nibadapter` | `NibTaskRunner.RunTask` 增量分派 `nib_go_eval`/`nib_rust_eval` 至编译缓存+离线执行流水线 |
| Create | `adapters/nib/eval_cache_test.go` | `nibadapter_test` | 假 `nib` Server 下编译预热、缓存命中、单飞去重与 5 探针对抗矩阵 `TestNibCodeEval_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/nib/code_eval.go`（规范化解析、校验与缓存键）

- 公共纯结构体与解析入口（零 `nib` 依赖）：
  ```go
  type CodeEvalSpec struct {
      Lang             string         `json:"lang,omitempty"`          // 缺省由 taskType 派生 ("go" | "rust")
      Code             string         `json:"code"`
      GoMod            string         `json:"go_mod,omitempty"`
      GoSum            string         `json:"go_sum,omitempty"`
      CargoToml        string         `json:"cargo_toml,omitempty"`
      CargoLock        string         `json:"cargo_lock,omitempty"`
      ToolchainVersion string         `json:"toolchain_version"`       // 必填精确版本，禁用 "latest"/*-latest
      TargetTriple     string         `json:"target_triple,omitempty"` // 默认 "linux/amd64"
      Profile          string         `json:"profile,omitempty"`       // Rust 默认 "dev"（opt-level=1），仅允许 "dev"|"release"
      Input            map[string]any `json:"input,omitempty"`
  }

  func ParseCodeEvalSpec(taskType string, payloadJSON []byte) (CodeEvalSpec, error)
  func ComputeBuildCacheKey(spec CodeEvalSpec) (string, error)
  ```
- 校验规则：
  - `ParseCodeEvalSpec` 从 `taskType` 派生默认 `Lang`（`"nib_go_eval"`→`"go"`、`"nib_rust_eval"`→`"rust"`），若 `payloadJSON` 显式携带相反 `lang` 直接拒收；
  - `Code` 非空且 `<= 256 KiB`；`ToolchainVersion` 非空且不含 `latest`；
  - `Lang == "go"` 时禁止携带 `CargoToml`/`CargoLock`；`Lang == "rust"` 时禁止携带 `GoMod`/`GoSum`、`Profile` 归一化为 `"dev"`（非法值拒收）；
  - `ComputeBuildCacheKey` 分别对 `Code`、`manifest`（`GoMod` 或 `CargoToml`）、`lock`（`GoSum` 或 `CargoLock`）做 LF 归一化后求 SHA-256，再对 canonical JSON 求最终 SHA-256 十六进制（前缀 `eval-`）。
- 完整 Schema 声明：
  - `task "nib_go_eval"`（`KindTask`、`ExecutionComplexOffload`、`MaxTimeout: 120s`）：属性 `code`（必填 `cty.String`）、`toolchain_version`（必填 `cty.String`）、`go_mod`（`cty.String`）、`go_sum`（`cty.String`）、`target_triple`（`cty.String`）、`input`（`cty.DynamicPseudoType`）；`Outputs: {"result": cty.DynamicPseudoType}`；
  - `task "nib_rust_eval"`（`KindTask`、`ExecutionComplexOffload`、`MaxTimeout: 120s`）：属性 `code`（必填 `cty.String`）、`toolchain_version`（必填 `cty.String`）、`cargo_toml`（`cty.String`）、`cargo_lock`（`cty.String`）、`profile`（`cty.String`）、`target_triple`（`cty.String`）、`input`（`cty.DynamicPseudoType`）；`Outputs: {"result": cty.DynamicPseudoType}`。

### 3.2 `adapters/nib/{client.go,eval_cache.go,runner.go}`（通道 Singleflight + 编译/运行分离）

- `adapters/nib/client.go`：`Config` 新增可选 `EvalCacheStore store.Store`，`New(cfg)` 初始化 `a.evalCache = newEvalArtifactCache(cfg.EvalCacheStore)`；
- `adapters/nib/eval_cache.go`（直接导入 `providers/nib` 复用 `ParseCodeEvalSpec` 与 `ComputeBuildCacheKey`）：
  - 导出 `func (a *Adapter) PrewarmCodeEval(ctx context.Context, taskType string, payloadJSON []byte) (EvalArtifactRecord, error)`；
  - **通道 Singleflight（零锁内 I/O、支持 `ctx` 取消、panic/错误安全清理）**：
    - `inflight map[string]*evalBuildCall`（`type evalBuildCall struct { done chan struct{}; rec EvalArtifactRecord; err error }`）；
    - 抢到领导权的协程在锁外提交构建任务，并通过 `defer` 在短临界区内 `delete(c.inflight, cacheKey)` 并 `close(call.done)`；
    - 跟随协程释放锁后执行 `select { case <-call.done: return call.rec, call.err case <-ctx.Done(): return EvalArtifactRecord{}, ctx.Err() }`；
  - **编译阶段**：每次构建尝试使用带尝试 nonce 的唯一构建 `TaskID`（防止瞬时 `FAILED` 后重试被 `nib` 去重卡在旧失败态！），提交 `Kind: "nerv.eval.build"`、`Tolerations: [TolerationDedicatedNerv]`、载荷标注 `phase: "compile"`、`cache_mounts: ["gomodcache"|"cargo_home", "sccache"]`、`verify_lockfile: true`；成功才写入内存与可选 `EvalCacheStore`（`StateManager("eval_cache", cacheKey)`）；
  - **运行阶段（`NibTaskRunner.RunTask` 分派）**：先调 `PrewarmCodeEval` 确保 `ArtifactRef` 就绪，再提交 `Kind: "nerv.task"`、`Tolerations: [TolerationDedicatedNerv]`、`Timeout: req.EffectiveTimeout()`（`<= 120s`）、载荷强制锁定 `phase: "run"`、`artifact_ref: rec.ArtifactRef`、`network: "none"`、`offline: true`、`frozen: true`、`read_only_fs: true`、`input: spec.Input`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，假 `nib` Server 零本地编译器）

1. **`providers/nib/code_eval_test.go`（Probe 1）**：
   - 验证 `ParseCodeEvalSpec` 从 `taskType` 自动派生 `Lang` 并拒收反向 `lang` 错配；验证 `nib_go_eval`（`go_mod`/`go_sum`）与 `nib_rust_eval`（`cargo_toml`/`cargo_lock` + 默认 `profile == "dev"`）校验规则、浮动 `toolchain_version = "latest"` 拒收、跨语言清单混传拒收、CRLF/LF 归一化后 `ComputeBuildCacheKey` 确定性一致，以及修改 1 字节 `go.mod`/`Cargo.toml` 即改变 `BuildCacheKey`；
2. **`adapters/nib/eval_cache_test.go`（含 `TestNibCodeEval_Adversarial`，Probe 2–5）**：
   - **Probe 2（通道 Singleflight 防惊群 + 等待者 `ctx` 取消不阻塞 + 缓存命中零重复编译）**：对同一 `nib_rust_eval`（带 `Cargo.toml`）并发发起 `8` 路 `RunTask`（其中 1 路在编译阻塞期间主动取消 `ctx`），断言被取消协程立即返回 `context.Canceled`、假 `nib` 仅收到 **1 次** `phase == "compile"` 请求、其余 `7` 路全部成功；再次调用断言 `compile` 仍为 `1`；
   - **Probe 3（运行期严格断网只读契约 + 失败编译零缓存污染且可重试成功）**：断言所有 `phase == "run"` 提交载荷强制包含 `network == "none"`、`offline == true`、`frozen == true`、`read_only_fs == true`；模拟首次编译返回 `FAILED` 断言未写入脏缓存，再次重试因使用新尝试构建 `TaskID` 成功编译并入缓存；
   - **Probe 4（`store.Store` 冷重启缓存命中 + 清单变更失效重建）**：使用持久化 `store.Store` 完成 `nib_go_eval` 首次编译后重建全新 `Adapter #2`，断言相同代码+`go.mod` 直接命中缓存（**0 次**新编译）；修改 `go.mod` 后立即触发 1 次新编译；
   - **Probe 5（零本地 `os/exec`、零 `providers/nib` 禁导与全局门禁收口）**：`go/parser` 静态断言 `providers/nib/code_eval.go` 与 `adapters/nib/eval_cache.go` 均零导入 `os/exec`，且 `providers/nib/code_eval.go` 零导入 `sofa/nib`/`nib`/`adapters/nib`；执行 `go run ./scripts/check-go-quality.go` 确认 `depguard`、`no_ctx_call_under_lock`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
