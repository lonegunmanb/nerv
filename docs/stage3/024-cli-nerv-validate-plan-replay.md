# 分片 024：`cmd/nerv` 唯一用户 CLI（`validate` / `plan` / `replay`）与 Step 1 里程碑闭环

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.2–§5.6 & §6.2、[../stage2/010-lang-loader-and-golden-registry.md](../stage2/010-lang-loader-and-golden-registry.md)、[../stage2/014-lang-static-gates-and-diagnostics.md](../stage2/014-lang-static-gates-and-diagnostics.md)、[../stage2/015-lang-plan-ir-and-nervplan-archive.md](../stage2/015-lang-plan-ir-and-nervplan-archive.md) 以及 [023-replay-harness-and-fake-runner.md](./023-replay-harness-and-fake-runner.md)。
> **前置依赖**：Stage 2（`010`–`015` `internal/lang`）、Stage 3（`022`–`023` `internal/replay`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片首次创建并冻结全仓唯一用户交付二进制 **`cmd/nerv`**（基于 `github.com/spf13/cobra`），以极薄 `internal/cli` 串联 Stage 2 编译器与 Stage 3 `ReplayHarness`，正式完成七步路线图 **Step 1（离线确定性内核与 `ReplayHarness`，零网络、零 `nib`）** 的端到端里程碑交付：

1. **唯一用户二进制与统一退出码契约（`cmd/nerv/main.go`、`internal/cli/root.go`）**：
   - `cmd/` 下**严禁**出现除 `cmd/nerv` 外的任何第二个入口；`cmd/nerv/main.go` 仅含信号上下文（`signal.NotifyContext`）与 `os.Exit(cli.Main(ctx, os.Args[1:], os.Stdout, os.Stderr))`；
   - `internal/cli` 采用 `cobra.Command` `RunE` + `SilenceUsage: true` + `SilenceErrors: true` + 依赖注入 `Options`，通过 `ExitError{Code, Err, Silent}` 统一三档退出码：**`0`（成功）**、**`1`（I/O / 归档损坏 / 运行期故障）**、**`2`（命令行参数错误、目录无 `.nerv.hcl` 或静态编译门禁 `[NERV001]`–`[NERV007]` 校验失败）**；
   - 提供只读 `DefaultStep1Registry()`（注册 Step 1 演示/测试所需的纯网络 `ExecutionPureNetworkIO` Schema 及明确标记为 `ExecutionComplexOffload` 的 `task` `nib_inspect_repo` 与 `reflex` `nib_run_task` Schema，供本地无 `nib` Fail-Closed 验证）。
2. **三大子命令闭环（`validate.go`、`plan.go`、`replay.go`）**：
   - `nerv validate [dir]`（`--nib` 默认 `false`、`--json`）：执行 `lang.LoadDirectory(cmd.Context(), dir)` → `lang.ValidateModule`，静态门禁违例精准返回退出码 `2`；
   - `nerv plan [dir] --out <file.nervplan>`（`--out` 必填、`--nib` 默认 `false`、`--json`）：执行 `lang.CompileDir(cmd.Context(), dir, reg, opts)` → `lang.WritePlan`，校验或同步环失败时绝不创建目标文件并返回退出码 `2`；
   - `nerv replay --plan <file.nervplan> --events <file.jsonl>`（`--plan`/`--events` 必填、`--blobs-dir` 可选、`--authz-epoch` 默认 `1`、`--json`）：加载防篡改 `.nervplan` 与 JSONL 流，经 `ReplayHarness` 驱动真实三大 Actor 并输出确定性 `ReplayReport`（JSON 或人类摘要）。
3. **Step 1 里程碑端到端验收（`cli_test.go`）**：覆盖 Cobra `SetArgs`/`SetOut`/`SetErr` 契约、单次 `go build` 真实二进制冒烟（Windows 自动加 `.exe` 后缀遵守 `tmgocheck`）以及 v2.3 §5.2（`sofa_run_sla`）、§5.3（`pr_auto_merge`）、§5.6（`retire`）三大核心场景 `validate -> plan -> replay` 全链路贯通。

- **绝对禁止事项**：
  - **严禁**在 `cmd/` 下新增任何第二个子目录/二进制；
  - **严禁**在 `internal/cli` 中实现 `watch`、`server --dev`、真实 HTTP 采集器、WebUI 或任何 `nib` 导入（留给 Step 2–7）；
  - **严禁**在子命令内部直接调用 `os.Exit` 或硬编码 `os.Stdout`/`os.Stderr`（必须全部写入 `cmd.OutOrStdout()` / `cmd.ErrOrStderr()` 并经 `RunE` 返回 `*ExitError`）。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `cmd/nerv/main.go` | `main` | 全仓唯一用户交付二进制入口（`signal.NotifyContext` + `os.Exit(cli.Main(ctx, os.Args[1:], os.Stdout, os.Stderr))`） |
| Create | `internal/cli/root.go` | `cli` | `ExitOK`/`ExitRuntimeError`/`ExitUsageOrValidationError`、`ExitError`、`Options`、`NewRootCmd`、`Execute`、`Main` 与 `DefaultStep1Registry` |
| Create | `internal/cli/validate.go` | `cli` | `nerv validate [dir]`（`--nib` 默认 `false`、`--json`）与 `ValidateOutput` JSON DTO |
| Create | `internal/cli/plan.go` | `cli` | `nerv plan [dir] --out <file.nervplan>`（`--out` 必填、`--nib`、`--json`）与 `PlanOutput` JSON DTO |
| Create | `internal/cli/replay.go` | `cli` | `nerv replay --plan <file> --events <jsonl>`（`--blobs-dir`、`--authz-epoch`、`--json`）与只读 `NewDirBlobStore`（完整实现 `spi.BlobStore` 4 方法） |
| Create | `internal/cli/cli_test.go` | `cli_test` | `SetArgs`/`SetOut`/`SetErr` 契约、v2.3 §5.2/§5.3/§5.6 Step 1 端到端闭环、`NewDirBlobStore` 路径穿越直测、真实二进制冒烟与 5 探针对抗矩阵 `TestCLI_Adversarial` |
| Modify | `go.mod` | — | 引入 `github.com/spf13/cobra` |
| Modify | `go.sum` | — | 由 `go mod tidy` 更新校验和 |

---

## 3. 保姆级实现细则

### 3.1 `cmd/nerv/main.go` 与 `internal/cli/root.go`

- **退出码与确定性错误分类**（零 `os.Exit` 散落、零脆弱字符串匹配）：
  ```go
  const (
      ExitOK                     = 0
      ExitRuntimeError           = 1
      ExitUsageOrValidationError = 2
  )

  type ExitError struct {
      Code   int
      Err    error
      Silent bool // true 表示子命令已向 stdout(--json) 或 stderr 输出结构化诊断，Execute 不重复打印
  }

  func (e *ExitError) Error() string { return e.Err.Error() }
  func (e *ExitError) Unwrap() error { return e.Err }
  ```
- `Options` 与入口函数：
  ```go
  type Options struct {
      Version  string
      Registry *lang.SchemaRegistry // nil 时使用 DefaultStep1Registry()
      Runner   spi.ActionRunner     // 可选，供测试注入 FakeActionRunner；nil 时 replay 默认新建 FakeActionRunner
      Blobs    spi.BlobStore        // 可选，优先于 --blobs-dir
  }

  func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
      return Execute(ctx, args, stdout, stderr, Options{})
  }
  ```
- `NewRootCmd(opts Options) *cobra.Command`：
  - `Use: "nerv"`、`Short: "The Machine's autonomous nervous system control plane"`、`SilenceUsage: true`、`SilenceErrors: true`、`Version: opts.Version`（空则 `"dev"`）；
  - 挂载 `newValidateCmd(opts)`、`newPlanCmd(opts)`、`newReplayCmd(opts)`；
  - **强制 `RunE` 包装铁律**：所有子命令的 `RunE` 必须将全部运行期错包装为 `&ExitError{Code: ExitRuntimeError, Err: err}`、全部校验/参数错包装为 `&ExitError{Code: ExitUsageOrValidationError, Err: err, Silent: ...}`；
  - `Execute(ctx, args, stdout, stderr, opts) int`：调用 `cmd.SetArgs(args)`、`cmd.SetOut(stdout)`、`cmd.SetErr(stderr)`、`cmd.ExecuteContext(ctx)`；若出错：
    - `errors.As(err, &exitErr)` → 若 `!exitErr.Silent` 打印至 `stderr`，返回 `exitErr.Code`；
    - 任意未包装的 `err`（必为 Cobra 未知标志、缺必填标志或 `Args` 校验错）→ 打印至 `stderr` 并确定性返回 `ExitUsageOrValidationError (2)`。
- `DefaultStep1Registry() *lang.SchemaRegistry`：确定性注册覆盖 v2.3 §5.2/§5.3/§5.5/§5.6 所需的纯网络 `ExecutionPureNetworkIO` Schema，同时按 `010` `BlockSchema.Validate()` 规范注册 `KindTask` `nib_inspect_repo`（`MaxTimeout: 120 * time.Second`、`Execution: spi.ExecutionComplexOffload`）与 `KindReflex` `nib_run_task`（`Idempotency: spi.IdempotencyNonReplayable`、`Execution: spi.ExecutionComplexOffload`），确保 `--nib=false` 默认本地模式严格触发 `[NERV005]` Fail-Closed！

### 3.2 `validate.go`、`plan.go` 与 `replay.go`（所有 JSON DTO 切片/map 零 `omitempty`）

- **`validate.go`**：
  - `Args: cobra.MaximumNArgs(1)`（默认目录 `"."`）；标志 `--nib`（`bool`, default `false`）、`--json`（`bool`, default `false`）；
  - 统一经 `loaded, loadDiags, err := lang.LoadDirectory(cmd.Context(), dir)`：
    - `err != nil`：`errors.Is(err, lang.ErrNoConfigFiles)` 包装为 `ExitUsageOrValidationError (2)`，其他目录 I/O / `ctx.Err()` 包装为 `ExitRuntimeError (1)`；
    - `loadDiags.HasErrors()`：短路跳过 `ValidateModule`，输出 `loadDiags`（`--json` 写 stdout / 文本写 stderr）并返回 `&ExitError{Code: ExitUsageOrValidationError, Err: ..., Silent: true}`；
    - 否则调用 `_, valDiags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{NibEnabled: nib})`，合并 `loadDiags` 与 `valDiags`；
  - `ValidateOutput { Valid bool \`json:"valid"\`; Diagnostics []DiagnosticItem \`json:"diagnostics"\` }`（`Diagnostics` 必为非 `nil` 切片、零 `omitempty`）；有错误时：`--json` 先将规范 JSON（`SetEscapeHTML(false)`）写至 `stdout` 再返回 `Silent: true` 的退出码 `2`；文本模式写 `lang.FormatDiagnostics(diags)` 至 `stderr` 并返回 `Silent: true` 的退出码 `2`。
- **`plan.go`**：
  - `Args: cobra.MaximumNArgs(1)`（默认 `"."`）；标志 `--out`（`string`, `MarkFlagRequired("out")`）、`--nib`（`bool`, default `false`）、`--json`（`bool`, default `false`）；
  - 调用 `plan, diags, err := lang.CompileDir(cmd.Context(), dir, reg, lang.ValidateOptions{NibEnabled: nib})`：
    - `err != nil`：绝不写盘；`errors.Is(err, lang.ErrNoConfigFiles)` 返回退出码 `2`，其他 I/O / `ctx.Err()` 返回退出码 `1`；
    - `diags.HasErrors() || plan == nil`：绝不写盘；`--json` 输出含 `Diagnostics` 非 `nil` 切片的 `PlanOutput` JSON 至 `stdout`，文本模式输出 `lang.FormatDiagnostics(diags)` 至 `stderr`，均返回 `Silent: true` 的退出码 `2`；
  - 调用 `lang.WritePlan(outPath, plan)`（I/O 失败包装为退出码 `1`）；成功时输出 `PlanOutput { PlanRevision, OutPath, NibRequired, GateCount, TimeoutCount, ReflexCount, EdgeCount, Diagnostics []DiagnosticItem \`json:"diagnostics"\` }`（`Diagnostics` 非 `nil`、零 `omitempty`）并返回 `0`。
- **`replay.go`**：
  - `Args: cobra.NoArgs`；标志 `--plan`（必填）、`--events`（必填）、`--blobs-dir`（可选）、`--authz-epoch`（`uint64`, default `1`）、`--json`（`bool`, default `false`）；
  - 校验 `--authz-epoch > 0`（为 `0` 返回退出码 `2`）；
  - `ErrReadOnlyBlobStore` + `NewDirBlobStore(dir string) spi.BlobStore`（编译期断言 `var _ spi.BlobStore = (*dirBlobStore)(nil)`，完整实现 `002` 全部 4 个方法）：
    - `Get(ctx, digest)`：校验 `ctx.Err()` 与 `spi.ValidateDigest(digest)`（封死 `../` 路径穿越），读取 `<dir>/<hexDigest>`（带 `//nolint:gosec // G304: digest validated via spi.ValidateDigest` 或 `os.OpenRoot`）；
    - `Stat(ctx, digest)`：校验 `ctx.Err()` 与 `spi.ValidateDigest(digest)`，`os.Stat` 返回 `spi.BlobRef{Digest: digest, SizeBytes: fi.Size(), ContentType: "application/octet-stream"}`；
    - `Put` / `Delete`：Fail-Closed 返回 `ErrReadOnlyBlobStore`；
  - 依次执行 `lang.LoadPlan(planPath)`（失败包装为退出码 `1`）→ `os.Open(eventsPath)` + `replay.LoadStream(f)`（打开文件失败退出码 `1`，JSONL 格式错退出码 `2`）→ `replay.NewHarness(cfg)` → `h.Run(ctx, records)`（运行错退出码 `1`）；
  - 成功时输出 `replay.ReplayReport` JSON（`--json`，`SetEscapeHTML(false)`）或确定性人类摘要表并返回 `0`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/cli/cli_test.go`（含核心契约测试、Step 1 里程碑闭环与 `TestCLI_Adversarial`，顶部映射 Probe 1–5）：

1. **退出码契约、`--json` 零混杂输出与 `--nib` 默认 Fail-Closed（Probe 1 & 2）**：
   - 合法 `.nerv.hcl` → `nerv validate --json` 退出码 `0`、`valid == true`、`diagnostics == []`；空目录（`ErrNoConfigFiles`）返回退出码 `2`；
   - 含 `[NERV006]` 明文密钥或含 `task "nib_inspect_repo"`（默认 `--nib=false` 触发 `[NERV005]`）→ `nerv validate --json` 与 `nerv plan --out <p> --json` 均返回退出码 `2`、stdout 为合法 JSON、stderr 为空，且**断言 `<p>` 文件不存在**；
   - 开启 `--nib=true` 后合法 `task` 规则通过 `validate` 与 `plan`（`NibRequired == true`）；
   - 缺失必填标志（`nerv plan` 缺 `--out`、`nerv replay` 缺 `--plan`）、未知标志与 `--authz-epoch=0` 均确定性返回退出码 `2`。
2. **Step 1 里程碑三大场景全链路闭环（v2.3 §5.2、§5.3、§5.6，Probe 3 & 5）**：
   - 在 `t.TempDir()` 中写入真实 `.nerv.hcl` 与 `.jsonl` 夹具，依次通过 `cli.Execute` 执行 `validate` → `plan --out unit.nervplan` → `replay --plan unit.nervplan --events stream.jsonl --json`，解析 stdout JSON `ReplayReport` 断言：
     - **§5.2 `sofa_run_sla`**：超时触发 `TimeoutActor` → `ReflexActor` → `reflex.succeeded`；
     - **§5.3 `pr_auto_merge`**：乱序到达信号经 `GateActor` 收敛触发 `ReflexActor`；
     - **§5.6 `retire`**：命中 `nerv { retire }` 后 `unit_status == "RESOLVED"` 且后续事件产生 `0` 新动作。
3. **篡改拦截、路径穿越直测与真实二进制冒烟（Probe 4 & 5）**：
   - 篡改 `.nervplan` 任意 1 字节 → `nerv replay` 返回退出码 `1`；
   - 直接单测 `cli.NewDirBlobStore(dir)`：验证 `Get`/`Stat` 拦截 `"sha256:../../etc/passwd"`、`Put`/`Delete` 返回 `ErrReadOnlyBlobStore`；同时验证合法 `PayloadRef` 经 `--blobs-dir` 正确水合；
   - 使用 `PureGoEnv`（`CGO_ENABLED=0`）单次 `go build -o <bin> ./cmd/nerv`（`if runtime.GOOS == "windows" { bin += ".exe" }` 遵守 `tmgocheck` `test_build_windows_exe`），真实进程调用 `--version` 与 `validate` 确认退出码 `0`。
4. **Stage 3 全局终验收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认 `gofmt`/`go vet`/`golangci-lint`/`hookspurity`/`deadcode`/`formallock`/`slowtest` 与三大 TLA+ 证明（**0s 缓存命中**）全部绿灯且热态 `< 30s`（**Step 1 里程碑圆满达成！**）。
