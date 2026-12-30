# 分片 036：`pkg/plugin/conformance` 插件一致性测试套件（`nerv-plugin-conformance`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §6.3、[../stage4/029-pkg-plugin-sdk.md](../stage4/029-pkg-plugin-sdk.md)、[../stage4/030-provider-github-issue-step2.md](../stage4/030-provider-github-issue-step2.md)、[../stage4/031-provider-sofa-runs.md](../stage4/031-provider-sofa-runs.md) 以及 [033](./033-provider-github-pr-state.md)–[035](./035-provider-github-merge-pr-cas.md)。
> **前置依赖**：Stage 4（`029`–`031`）、Stage 5（`033`–`035`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片落地架构蓝图 v2.3 §6.3 中的 **`nerv-plugin-conformance` 插件一致性测试套件**（隔离于独立测试子包 `pkg/plugin/conformance`，绝不向生产 `pkg/plugin` 或 `cmd/nerv` 泄漏 `"testing"` 依赖），一次性以统一契约验收 `providers/github`（4 信号 + 2 动作）与 `providers/sofa`（1 信号 + 1 动作），并为未来 Step 5–7 的 `typesafe`/`r42`/`erya`/`nib` 及第三方 `nerv-provider-*` 插件提供开箱即用的准入门禁：

1. **统一一致性测试套件（`pkg/plugin/conformance/suite.go`）**：导出 `ProviderFixture`、`PollerFixture`、`ActionFixture`（含 `SampleRemoteRef`）与 `RunProviderConformance(t *testing.T, fx ProviderFixture)`，自动执行 6 组标准化契约子测试——元数据与 Schema 合法性、未知原语 Fail-Closed、`spi.RequireLocalSafe` Fail-Closed、金丝雀密钥零泄漏（安全兼容 `err == nil` 的 `ActionStatusFailed` 回执）、畸形游标/`remoteRef` Fail-Closed 以及取消上下文快速退出。
2. **双官方 Provider 全量验收 + 负控自检（`pkg/plugin/conformance/conformance_test.go`）**：基于 `httptest.NewServer` 对真实 `github.NewProvider()` 与 `sofa.NewProvider()` 跑通全量 `RunProviderConformance`，并编写负控测试验证坏插件（泄漏密钥到 `err` 或 `receipt.ErrorMessage`、绕过 `RequireLocalSafe`、畸形游标/畸形 `remoteRef` 放行、漏测原语）均被精准拦截。

- **绝对禁止事项**：
  - **严禁**在 `pkg/plugin/` 顶层包导入 `"testing"`（仅允许在 `pkg/plugin/conformance` 与 `*_test.go` 中导入）；
  - **严禁**在 `pkg/plugin/conformance` 中导入 SQLite 驱动、`internal/runtime/*` 或任何 `nib` 包；
  - **严禁**发起真实公网 HTTP 请求（全部使用 `httptest.NewServer` + `deps.HTTPClient`）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `pkg/plugin/conformance/suite.go` | `conformance` | `PollerFixture`、`ActionFixture`、`ProviderFixture` 与 `RunProviderConformance(t, fx)`（6 组标准化契约子测试 + 内部可测校验函数供负控复用） |
| Create | `pkg/plugin/conformance/conformance_test.go` | `conformance_test` | 对真实 `providers/github` 与 `providers/sofa` 运行全量 `RunProviderConformance` + 坏插件负控测试 + 5 探针对抗矩阵 `TestPluginConformance_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `pkg/plugin/conformance/suite.go`

- 冻结夹具结构体：
  ```go
  type PollerFixture struct {
      Spec      spi.CollectorSpec
      Deps      plugin.ProviderDeps
      ErrorSpec *spi.CollectorSpec // 可选：指向返回 401/500 的 httptest 服务，用于金丝雀密钥零泄漏检测
  }

  type ActionFixture struct {
      ActionType      string
      ConfigJSON      []byte
      ErrorCfgJSON    []byte // 可选：指向返回 401/500 的 httptest 服务，用于金丝雀密钥零泄漏检测
      Deps            plugin.ProviderDeps
      SampleRequest   spi.ActionRequest
      SampleRemoteRef string // 合法格式 remoteRef（如 "github.github_comment_issue:o/r#1:10"），供 ContextCancellation 测试 Reconcile 穿透至网络/密钥层
  }

  type ProviderFixture struct {
      Provider            plugin.Provider
      CanarySecret        string // 非空时校验任意错误与 ActionReceipt 字段绝不含此明文
      AllowComplexOffload bool   // Step 1-6 默认 false；仅 Step 7 nib Provider 显式设 true
      Pollers             []PollerFixture
      Actions             []ActionFixture
  }
  ```
- `RunProviderConformance(t *testing.T, fx ProviderFixture)` 依次执行 6 组 `t.Run` 子测试（每组底层由返回 `error` 的纯检查函数实现，便于负控测试直接断言坏插件触发失败而不污染 `t.Failed()`！）：
  1. **`MetadataAndSchemas`**：校验 `Provider != nil`、`Name()` 非空白无首尾空格；校验所有 `Schemas()` 通过 `Validate()`、`s.Provider == Provider.Name()`、无重复 `(Kind, TypeName)`、可无冲突注册至 `plugin.NewRegistry()` 与 `lang.NewSchemaRegistry()`；当 `!AllowComplexOffload` 时断言全部 `Schema.Execution == spi.ExecutionPureNetworkIO`；验证 `fx.Pollers` 覆盖全部 `KindSignal`、`fx.Actions` 覆盖全部 `KindReflex`（防漏测原语！）；
  2. **`UnknownTypeRejection`**：向 `NewPoller` 与 `NewActionHandler` 传入 `"__unknown_nerv_type__"` 必须返回非 `nil` 错误；
  3. **`RequireLocalSafeFailClosed`**：当 `!AllowComplexOffload` 时，对每个 `ActionFixture` 克隆 `SampleRequest` 并置 `Execution = spi.ExecutionComplexOffload` 调用 `Execute`，断言返回 `errors.Is(err, spi.ErrNibRequired)`；
  4. **`ZeroSecretLeakage`**：当 `CanarySecret != ""` 时：
     - 对每个 `ErrorSpec != nil` 的 `PollerFixture`：调用 `pollFn`，断言 `err != nil` 且 `!strings.Contains(err.Error(), fx.CanarySecret)`；
     - 对每个 `len(ErrorCfgJSON) > 0` 的 `ActionFixture`：调用 `Execute`，**先断言确实未成功（`err != nil || receipt.Status != spi.ActionStatusSucceeded`）**，仅在 `err != nil` 时检查 `!strings.Contains(err.Error(), fx.CanarySecret)`（绝不在 `err == nil` 时 panic！），并**无条件断言 `receipt.ErrorMessage` 与 `receipt.RemoteRef` 均不含 `fx.CanarySecret`**；
  5. **`MalformedInputsFailClosed`**：对每个 `PollerFixture` 传入畸形游标 `"{not-json"` 必须返回非 `nil` 错误；对每个 `ActionFixture` 调用 `Reconcile(ctx, "op-conformance", "invalid.prefix:../bad")` 必须返回错误或 `ActionStatusUnknown`（**绝不允许返回 `ActionStatusSucceeded`**！）；
  6. **`ContextCancellation`**：传入已取消 `ctx`，校验每个 `pollFn` 与 `ActionHandler.Execute`、`ActionHandler.Reconcile(canceledCtx, "op-cancel", af.SampleRemoteRef)` 快速返回 `errors.Is(err, context.Canceled)`（兼容直接 `ctx.Err()` 与 `net/http` `*url.Error` 包装）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`pkg/plugin/conformance/conformance_test.go`（顶部映射 Probe 1–5）：

1. **Probe 1（官方双 Provider 全量一致性验收）**：
   - `TestGitHubProvider_Conformance`：以 `httptest.NewServer`（正常 + `401` 错误端点）对真实 `github.NewProvider()` 全量覆盖 4 信号（`github_issue_comment`、`github_pr_state`、`github_checks_rollup`、`github_pr_review`）与 2 动作（`github_comment_issue`、`github_merge_pr`，含合法 `SampleRemoteRef`）跑通 `RunProviderConformance`；
   - `TestSofaProvider_Conformance`：以 `httptest.NewServer`（正常 + `401` 错误端点）对真实 `sofa.NewProvider()` 全量覆盖 `sofa_run_event` 与 `sofa_new_run`（含 `SampleRemoteRef`）跑通 `RunProviderConformance`。
2. **Probe 2（负控测试：核心违例拦截）**：
   - 构造坏插件分别违反：（a）泄漏 `CanarySecret` 到 `err.Error()`、（b）绕过 `spi.RequireLocalSafe`、（c）畸形游标静默返回 `nil`、（d）漏传某 `KindReflex` 夹具 → 断言对应纯检查函数均精准返回错误！
3. **Probe 3（负控测试：`err == nil` 回执泄漏与畸形 `remoteRef` 误成功）**：
   - 坏动作处理器返回 `(spi.ActionReceipt{Status: spi.ActionStatusFailed, ErrorMessage: "bad token: " + canary}, nil)`（`err == nil`）→ 断言 `ZeroSecretLeakage` 精准拦截且零 panic；
   - 坏动作处理器对畸形 `remoteRef` 返回 `ActionStatusSucceeded` → 断言 `MalformedInputsFailClosed` 精准拦截。
4. **Probe 4（深拷贝隔离与无副作用校验）**：
   - 验证 `RunProviderConformance` 不会原地修改调用方传入的 `SampleRequest.Execution`、`Spec` 或 `ConfigJSON`。
5. **Probe 5（依赖隔离红线与全局门禁收口）**：
   - 断言 `pkg/plugin` 顶层包零导入 `"testing"`，`pkg/plugin/conformance` 零导入 `internal/runtime/*`/`internal/store`/`modernc.org/sqlite`/`nib`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认全部通过 `< 30s`。
