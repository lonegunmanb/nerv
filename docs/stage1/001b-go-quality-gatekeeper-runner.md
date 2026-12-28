# 分片 001b：`.custom-gcl.yml` 与 `< 60s` 跨平台 Go 质检门禁总控（`scripts/check-go-quality.go`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）与 [AGENTS.md](../../AGENTS.md)。
> **前置依赖**：分片 `001a`（`go.mod`、`scripts/qualityscope`、`tools/slowtest`、`tools/formallock`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=2, G=0 => SWU=8`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片把 `001a` 的三个纯函数核心库组装成跨平台单命令总控门禁 `go run ./scripts/check-go-quality.go`，并打通 `.golangci.yml` 中 `tmgocheck` 自定义插件的零手工自动构建/缓存：

1. **`.custom-gcl.yml` + `.gitignore` 更新**：声明 `golangci-lint` v2 自定义构建清单（集成 `github.com/lonegunmanb/tmgocheck`），输出到仓库内被 `.gitignore` 忽略的 `./.cache/gcl/nerv-golangci-lint`（Windows 带 `.exe`），避免污染工作区。
2. **`scripts/check-go-quality.go`**：串联 LF 规范化 `gofmt`（跳过 `testdata/`）、`git -z` 增量改动收集 + `qualityscope.ExpandReverseDeps`、`go vet`（含显式 `go vet ./scripts/check-go-quality.go`）、`custom-gcl` 运行、并发重叠执行 `go test -json`（+ `slowtest`）+ `deadcode -test -json`（解析 JSON 输出 fail-closed）+ `formallock.CheckRepo` + 存在时的 `tools/hookspurity/cmd/hookspurity`，以及按需触发 `scripts/verify-tla.go`（绝不默认 `--force`）。

- **绝对禁止事项**：
  - **严禁**修改 `001a` 核心库的公开签名（除非发现真实缺陷并同步更新单测）；
  - **严禁**引入任何 POSIX 专属 shell 命令（`bash`/`grep`/`find`）；
  - **严禁**把 `.cache/` 下的构建产物提交到 Git；
  - **严禁**默认向 `verify-tla.go` 传递 `--force`。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `.custom-gcl.yml` | — | `golangci-lint` v2 自定义插件清单（`version: v2.16.0`，`destination: ./.cache/gcl`，`name: nerv-golangci-lint`，插件 `github.com/lonegunmanb/tmgocheck`） |
| Modify | `.gitignore` | — | 追加 `.cache/`（忽略自定义 `golangci-lint` 缓存产物） |
| Create | `scripts/check-go-quality.go` | `main` (`//go:build ignore`) | 跨平台总门禁入口与自举编排（`gofmt` + `git -z` 作用域 + `vet`/`custom-gcl` + 并发重叠 `go test`/`deadcode`/`formallock`/`hookspurity` + 按需 `verify-tla.go`） |

---

## 3. 保姆级实现细则

### 3.1 `.custom-gcl.yml` 与 `golangci-lint` 自定义二进制解析

- `.custom-gcl.yml` 内容固定指向本地缓存目录 `./.cache/gcl`：
  ```yaml
  version: v2.16.0
  destination: ./.cache/gcl
  name: nerv-golangci-lint
  plugins:
    - module: github.com/lonegunmanb/tmgocheck
      version: latest
  ```
- `check-go-quality.go` 中 `resolveGolangCILint(env)` 解析顺序：
  1. 若环境变量 `NERV_GOLANGCI_LINT` 非空，直接使用其指定路径；
  2. 检查 `./.cache/gcl/nerv-golangci-lint`（Windows 为 `.exe`），存在且修改时间不早于 `.custom-gcl.yml` 则直接复用（0s 热启动）；
  3. 否则通过 `golangci-lint custom`（优先 `PATH`，缺失时 `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 custom`）一次性构建并缓存到 `./.cache/gcl/`；构建失败则 fail-closed 报错并给出明确修复指引。

### 3.2 命令行标志与跨平台环境变量

- `--full`（env `NERV_QUALITY_FULL`）：强制全仓 lint + 全仓 `go test`；
- `--no-race`（env `NERV_NO_RACE`）：在 `--full` 模式下显式禁用 `-race`；未禁用时通过 `hasCCompiler()` 探测 `CC` 环境变量或 `exec.LookPath("gcc")` / `exec.LookPath("clang")`，有 C 编译器才追加 `-race`（仅该 `-race` 测试进程恢复宿主 `CGO_ENABLED`，其余命令保持 `PureGoEnv` `CGO_ENABLED=0` 共享缓存）；
- `--force-tla`（env `NERV_FORCE_TLA`，默认 `false`）：显式忽略 `proofs.lock.json` 缓存；
- `--all-tla`（env `NERV_ALL_TLA`，默认 `false`）：强制触发 `verify-tla.go`；
- `--with-integration`（env `NERV_WITH_INTEGRATION`，默认 `false`）：追加 `go test -tags=integration`。

### 3.3 五阶段执行流水线（打印阶段耗时 + 总耗时）

1. **LF 规范化 `gofmt` 检查**：
   - 遍历仓库 `.go` 文件，跳过 `.git`、`vendor`、`node_modules`、`.cache`、`testdata`、`.nerv*`；
   - 将文件内容 `\r\n` 归一化为 `\n` 后与 `format.Source` 比对，任一不匹配直接列出文件并 fail-closed。
2. **增量作用域与反向依赖计算**：
   - 非 `--full` 时执行 `git status --porcelain -z`（正确解析重命名对 `R  old\0new` 与含空格/非 ASCII 路径）并合并 `git diff --name-only -z HEAD`（若 `git` 不可用或 `HEAD` 尚无提交，fail-closed 回退 `Full = true`）；
   - 经 `qualityscope.Select(changed)` 判定：
     - 若 `!sel.Full && !sel.NonDocChanged && !opts.allTLA`（确实存在改动且全部为纯文档）：运行 `formallock.CheckRepo(".")` 后秒级返回 `0`；
     - 否则通过 `go list -json ./...` 收集 `[]qualityscope.PackageMeta`，调用 `qualityscope.ExpandReverseDeps` 得到相对 `./` 目标包列表（`fullFallback == true` 时回退 `./...`）。
3. **前置快速静态检查（`PureGoEnv` `CGO_ENABLED=0`）**：
   - 运行 `go vet <targets>`，并**显式追加 `go vet ./scripts/check-go-quality.go`**（因 `//go:build ignore` 使其不在 `./...` 中）；
   - 运行 `<custom-gcl> run --allow-parallel-runners <lintTargets>`（`sel.LintAll || opts.full` 时跑 `./...`，否则跑 `<targets>`）。
4. **并发重叠组（`sync.WaitGroup`，全部使用 `PureGoEnv`，`-race` 除外）**：
   - **测试任务**：运行 `go test -json -count=1 <targets>`，流式喂入 `slowtest.ParseJSON` → `slowtest.Evaluate`（读取 `scripts/slow-test-allowlist.txt` 与 `NERV_SLOW_TEST_BUDGET`）；若退出非零或 `len(summary.FailedPackages) > 0` 输出 `FailureOutput` 并失败；若 `!report.OK()` 输出 `report.Error()` 并失败；通过时打印 `report.FormatTop(5)`；
   - **`deadcode` 零死代码门禁**：运行 `deadcode -test -json ./...`（优先 `PATH`，缺失时 `go run golang.org/x/tools/cmd/deadcode@latest`），**必须解码 JSON 数组 stdout**，只要任意包存在 `len(Funcs) > 0`（排除生成文件与 AST 标记白名单），立即 fail-closed 列出 `pkg:func (file:line)`（绝不能仅看退出码 `0`！）；
   - **`formallock` 门禁**：调用 `formallock.CheckRepo(".")` 并在有违规时 fail-closed；
   - **`hookspurity` 门禁（按需自动激活）**：当 `tools/hookspurity/cmd/hookspurity/main.go` 存在时（分片 `002` 落地后），执行 `go run ./tools/hookspurity/cmd/hookspurity ./...`。
5. **按需 TLA+ 证明**：
   - 仅当 `scripts/verify-tla.go` 存在（分片 `009` 落地后）且满足 `sel.RunFormalCheck || opts.allTLA || opts.forceTLA || !fileExists("verification/tla/generated/proofs.lock.json")` 时，执行 `go run ./scripts/verify-tla.go`（仅当 `opts.forceTLA == true` 时传 `--force`）。

---

## 4. 必测自举验收清单

1. **全量自举**：在仓库根目录执行 `go run ./scripts/check-go-quality.go --full`，首次构建 `nerv-golangci-lint` 缓存后退出码为 `0`；再次热态运行总耗时 **`< 30s`**（远低于 `<= 60s` 红线）。
2. **干净工作树 Fail-Closed 验证**：在无未提交改动时运行 `go run ./scripts/check-go-quality.go`（不加 `--full`），必须执行全仓检查（不得误判为纯文档 0s 跳过）。
3. **纯文档增量秒级跳过验证**：仅触碰 `docs/stage1/README.md` 后运行默认模式，确认跳过 `go test` 并在 `< 5s` 内通过。
4. **`deadcode` 负控验证（人工/临时验证后还原）**：临时添加一个未被引用的私有函数并运行 `check-go-quality.go`，确认尽管 `deadcode` 退出码为 `0`，门禁仍精准拦截并返回非零退出码。
