# 分片 001a：`go.mod` 与纯标准库质检核心库（`qualityscope` / `slowtest` / `formallock`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）与 [AGENTS.md](../../AGENTS.md)。
> **前置依赖**：无（Stage 1 首个独立分片）。
> **工作量预算**：`C=3, B=1, L=0 (0 LOC), S=5, G=0 => SWU=9`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片只交付 **100% 纯 Go 标准库（零第三方依赖）的仓库模块文件与三大可单测质检核心库**，不涉及任何外部 CLI 调用（外部工具编排留给 `001b`）：

1. **`go.mod`**：初始化 `module github.com/lonegunmanb/nerv`（`go 1.27`），零 CGo、零 `nib`、零第三方依赖。
2. **`scripts/qualityscope`**：纯函数增量作用域与反向依赖闭包库（`PureGoEnv`、`IsDocOnly`、`Select`、`ExpandReverseDeps`、`PlanOverlapChecks`）。
3. **`tools/slowtest` + `scripts/slow-test-allowlist.txt`**：`go test -json` 流式解析器、单测耗时预算（默认 `15s`）与强制带理由的白名单校验器。
4. **`tools/formallock`**：基于 `go/parser` + `go/build/constraint` 的 `//go:build formal` 静态缓存门禁检查器（通过包内调用图穿透检测 + 防环遍历，杜绝正向 TLC 测试绕过 `proofs.lock.json`）。

- **绝对禁止事项**：
  - **严禁**引入任何第三方 Go 依赖；
  - **严禁**在本分片编写 `scripts/check-go-quality.go`、`.custom-gcl.yml` 或任何 `exec.Command` 调用；
  - **严禁**创建 `cmd/` 或 `internal/` 目录。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `go.mod` | — | `module github.com/lonegunmanb/nerv`（`go 1.27`，零第三方依赖） |
| Create | `scripts/qualityscope/qualityscope.go` | `qualityscope` | `PureGoEnv`、`IsDocOnly`、`Select`、`ExpandReverseDeps`、`PlanOverlapChecks` |
| Create | `scripts/qualityscope/qualityscope_test.go` | `qualityscope_test` | 增量判定、干净树 fail-closed、反向依赖闭包与 5 探针对抗测试 |
| Create | `tools/slowtest/slowtest.go` | `slowtest` | `ParseJSON`、`ParseAllowlist`、`ResolveBudget`、`Evaluate`、`Report` 格式化 |
| Create | `tools/slowtest/slowtest_test.go` | `slowtest_test` | 失败输出缓冲、编译错误噪声处理、边界精度与 5 探针对抗测试 |
| Create | `scripts/slow-test-allowlist.txt` | — | 显式慢测试白名单（初始仅含格式注释头，零条目） |
| Create | `tools/formallock/formallock.go` | `formallock` | `CheckRepo`、`Violation`、`FormatViolations`（约束求值 + 防环调用图可达性） |
| Create | `tools/formallock/formallock_test.go` | `formallock_test` | 正例、`!formal` 排除、多层/互递归 helper 穿透、字符串字面量伪装拦截与 5 探针对抗测试 |

---

## 3. 保姆级实现细则

### 3.1 `scripts/qualityscope/qualityscope.go`

- **`PureGoEnv(env []string) []string`**：克隆输入切片（严禁原地修改调用方底层数组），将所有大小写不敏感的 `CGO_ENABLED=*` 去重并统一替换为单一 `CGO_ENABLED=0`。
- **`IsDocOnly(path string) bool`**：将 `\` 归一化为 `/` 并去掉前导 `./` 后，判断 `.md` 后缀或 `docs/`、`specs/`、`.specify/`、`.agents/` 前缀。
- **`Select(changed []string) Selection`**：
  - `Selection` 字段：`Full bool`、`LintAll bool`、`NonDocChanged bool`、`RunFormalCheck bool`、`AddDirs []string`；
  - **Fail-Closed 干净树规则**：若 `len(changed) == 0`（干净工作树或无法获取 diff），直接返回 `Selection{Full: true, LintAll: true, NonDocChanged: true}`，**严禁**误判为纯文档跳过全部检查；
  - 对每个改动路径先归一化（`\` → `/`，去前导 `./`）：
    - 触发 `Full = true` 的路径：`go.mod`、`go.sum`、`.custom-gcl.yml`、`scripts/slow-test-allowlist.txt`、`scripts/check-go-quality.go`、`internal/protocol/`、`internal/spi/`；
    - 触发 `LintAll = true` 的路径：`.golangci.yml`（同时触发全仓 lint，不强制全仓跑无关单测）；
    - 触发 `RunFormalCheck = true` 的路径：`contracts/actors/`、`tools/specgen/`、`internal/tlcrunner/`、`scripts/verify-tla.go`、`verification/tla/`；
    - 非文档路径均置 `NonDocChanged = true`，并将该文件所属包目录加入去重后的 `AddDirs`：若路径包含 `/testdata/`，向上折叠到 `testdata` 的父目录（确保改动 `testdata/*` 能触发所属包测试）。
- **`ExpandReverseDeps(pkgs []PackageMeta, seedDirs []string) (relTargets []string, fullFallback bool)`**：
  - `type PackageMeta struct { Dir string; ImportPath string; Imports []string; TestImports []string; XTestImports []string }`（`Dir` 为仓库相对 `/` 路径，根目录为 `"."`）；
  - 若某个 `seedDir` 在 `pkgs` 中找不到（例如包被删除/重命名），返回 `fullFallback = true` 以 fail-closed 回退全仓；
  - 建立反向边图（合并 `Imports`、`TestImports`、`XTestImports` 中属于本仓 `pkgs` 的边），从种子包 BFS 求完整反向依赖闭包，去重、字典序排序并格式化为 `./<dir>`（根目录为 `"."`）。
- **`PlanOverlapChecks(hasHooksPurity bool) OverlapChecks`**：
  - 返回 `OverlapChecks{Deadcode: true, HooksPurity: hasHooksPurity, FormalLock: true}`（`formallock.CheckRepo` 在无 formal 文件时耗时 `< 5ms`，始终无条件运行，避免循环探测）。

### 3.2 `tools/slowtest/slowtest.go`

- `const DefaultBudget = 15 * time.Second`、`const AllowlistPath = "scripts/slow-test-allowlist.txt"`、`const MaxFailureOutputBytes = 64 * 1024`。
- **`ParseJSON(r io.Reader) (JSONSummary, error)`**：
  - `type JSONSummary struct { Timings []Timing; FailedPackages []string; FailureOutput string }`；
  - 逐行读取（使用 `bufio.Reader` 处理超长行，避免 `bufio.Scanner` 64KiB token 溢出）：
    - 仅当 `strings.HasPrefix(strings.TrimSpace(line), "{")` 时按 JSON 解码；若解码失败返回明确错误（普通编译器报错行如 `foo.go:10: syntax error: unexpected }, expecting {` 不以 `{` 开头，归入非 JSON 文本缓冲而不误报 JSON 错误）；
    - 对每个包的 `Action == "output"` 或 `"build-output"`，先按包键缓冲（单包上限 `32 KiB`）；当收到该包的 `Action == "fail"` 或 `"build-fail"` 时，将该包缓冲提升写入 `FailureOutput`（总上限 `MaxFailureOutputBytes`，超长追加 `"\n... [truncated]"`）并去重记录到 `FailedPackages`；
    - 仅统计顶层通过测试（`Action == "pass"` 且 `Test != ""` 且 `!strings.Contains(Test, "/")`），忽略 `Action == "skip"`；耗时按 `time.Duration(math.Round(ev.Elapsed * float64(time.Second)))` 转换，避免浮点精度漂移。
- **`ParseAllowlist(r io.Reader) (map[string]AllowlistEntry, error)`**：
  - 格式：`<pkg-rel-path> <TestName> # <reason>`；忽略空行与 `#` 开头注释行；
  - 必须同时校验：① 存在非空 `# <reason>`；② 左侧恰好 2 个空白分隔字段；③ 不允许重复 `<pkg-rel-path> <TestName>` 键；任一违规返回带行号的错误。
- **`ResolveBudget(envVal string, defaultBudget time.Duration) (time.Duration, error)`**：空串回退 `defaultBudget`，`"0"` 返回 `0`（禁用预算但仍渲染 Top-N），其余用 `time.ParseDuration` 解析，负值或非法格式报错。
- **`Evaluate(timings []Timing, budget time.Duration, allowlist map[string]AllowlistEntry) Report`**：按耗时降序（同耗时按 `Package`/`Test` 字典序稳定排序）填充 `Top`；`budget > 0` 时所有 `Elapsed > budget` 且未在白名单中的测试填入 `Violations`。

### 3.3 `tools/formallock/formallock.go`

- **`CheckRepo(root string) ([]Violation, error)`**：
  - 跳过目录：`.git`、`.agents`、`.specify`、`testdata`、`vendor`、`node_modules`、`.cache`、以及 `.nerv*`；
  - 仅检查 `*_test.go`，通过 `go/build/constraint` 解析所有 `//go:build` 约束表达式 `expr`：
    - 文件判定为 formal 测试的充要条件：`expr.Eval(func(tag string) bool { return tag == "formal" }) && !expr.Eval(func(string) bool { return false })`（精准放行 `//go:build formal` 与 `//go:build formal || all`，精准排除 `//go:build !formal` 与无约束文件）；
  - 在每个命中包内构建同包函数调用图（`funcName -> calleeFuncNames`），用 **带 `visited` 集合的 DFS**（免疫互递归 helper 死循环）分析每个顶层 `Test*(t *testing.T)`：
    - **负控豁免**：函数名包含 `NegativeControl`、`Mutation` 或 `FailsOn` 时豁免；
    - **TLC 调用识别**：函数体或其可达同包 helper 中调用了标识符/选择符名称匹配 `tlcrunner.Run`、`RunTLC`、`VerifyModel`、`ExecuteTLC` 的函数；
    - **锁校验识别（严禁裸字符串字面量伪装！）**：函数体或其可达同包 helper 中必须存在对锁校验函数/方法的**实际调用**（名称匹配 `VerifyCached`、`CheckLock`、`CheckProofLock`、`LoadProofLock`、`ShouldSkipTLC`），单写 `t.Log("proofs.lock.json")` 或未使用的字符串常量必须被拦截报 `Violation{File, Line, Func, Reason}`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

每个测试文件均包含独立 `Test<Pkg>_Adversarial` 矩阵（顶部 5 行注释显式映射 Probe 1–5）：

1. **`scripts/qualityscope/qualityscope_test.go`**：
   - `changed == nil` / `[]string{}` → `Full == true`（fail-closed，绝不静默跳过）；
   - 纯文档（`docs/stage1/README.md`、`specs/001/spec.md`、`docs\a.md`）→ `NonDocChanged == false`、`Full == false`；
   - `.golangci.yml` → `LintAll == true && Full == false`；`scripts/slow-test-allowlist.txt` / `.custom-gcl.yml` / `go.mod` → `Full == true`；
   - `tools/hookspurity/testdata/src/bad.go` → 折叠到 `tools/hookspurity`；
   - `PureGoEnv` 面对大小写混合重复键（`cgo_enabled=1`、`CGO_ENABLED=1`）去重为唯一 `CGO_ENABLED=0`，且不篡改输入切片底层数组；
   - `ExpandReverseDeps` 覆盖传递反向依赖（`A -> B -> C`，含 `TestImports`/`XTestImports`）、环路安全终止，以及已删除包目录触发 `fullFallback == true`。
2. **`tools/slowtest/slowtest_test.go`**：
   - 顶层 `TestA`（`15.000s` 通过，`15.001s` 违规）；子测试 `TestA/sub` 不重复计入顶层；`Action == "skip"` 不计入；
   - `output` / `build-output` 缓冲仅在收到 `fail` / `build-fail` 时提升写入 `FailureOutput`，超过 `64 KiB` 安全截断；
   - 含 `{` 的普通编译器报错行（`main.go:5: syntax error: unexpected }, expecting {`）不误报 JSON 解析错误；但以 `{` 开头的残缺 JSON 必须报错；
   - 白名单缺 `# reason`、重复 key、字段数非法均返回带行号错误；`ResolveBudget("-1s")` 报错，`"0"` 禁用预算。
3. **`tools/formallock/formallock_test.go`（在 `t.TempDir()` 构造夹具）**：
   - `//go:build formal` 正例调 `VerifyCached` + `tlcrunner.Run` → 零违规；
   - `//go:build !formal` 调 `tlcrunner.Run` → 排除，零违规；
   - `TestGate_NegativeControl_Mutation` 调 `tlcrunner.Run` → 负控豁免，零违规；
   - `TestGate_BypassWithLog` 写 `t.Log("proofs.lock.json")` 后调 `tlcrunner.Run` → **必须拦截报违规**；
   - `TestGate_ViaHelper` 经两层同包 helper 调 `tlcrunner.Run` → **必须穿透拦截**；
   - `TestGate_MutualRecursion` 含互递归 helper `h1 <-> h2 -> tlcrunner.Run` → 正常终止且精准拦截（无死循环）。
4. **验收命令**：`go vet ./...` 与 `go test -count=1 ./...` 全绿且 `< 5s`（所有导出函数含 `FormatTop`/`FormatViolations`/`Report.Error` 必须在各自单测中被调用，以确保 `001b` 的 `deadcode -test` 零告警）。
