# 分片 014：`internal/lang` 静态编译门禁（`[NERV001]`/`[NERV004]`/`[NERV005]`/`[NERV006]`/`[NERV007]`）与统一校验入口

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.3–§2.4 & §3.0，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 I、III、IV。
> **前置依赖**：分片 `010`–`012`、`013a`、`013b`。
> **工作量预算**：`C=5, B=2, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片补齐 `nerv` 七项静态编译门禁中剩余的五项（`[NERV001]`、`[NERV004]`、`[NERV005]`、`[NERV006]`、`[NERV007]`），并提供空指针安全的单入口 `ValidateModule` 串联 `010`–`014` 全管线输出确定性诊断：

1. **`[NERV001]` 模型快照锁定门禁**：拦截 `provider.Model` 与 `judge.Model` 中的浮动别名（`latest`、`*-latest`、`*-nightly`、`*-canary`、`*-preview`、`*`），并强制每个 `judge` 块必须解析到非空已锁定模型快照（自身 `Judge.Model` 或其绑定 `ProviderBlock.Model`）。
2. **`[NERV004]` Speed 0 纯洁性门禁**：递归遍历 `gate`（`on`/`merge`/`derived`/`gc`）、`timeout.while`、`neuron`（`inputs`/`emits`）与 `locals` 中全部 HCL AST 表达式，拦截非确定性或外部 I/O 函数调用（`timestamp`、`plantimestamp`、`now`、`time_now`、`uuid`、`uuidv4`、`random*`、`http*`、`env`、`file`、`filebase64`、`fileset`、`templatefile`）。
3. **`[NERV005]` `task` 单跳只读约束 & 无 `nib` 模式 Fail-Closed 门禁**：校验每个 `task` 超时 `<= 120s`；当 `ValidateOptions.NibEnabled == false`（默认本地零 `nib` 模式）时，遇到任何 `task` 块或任意 `Schema.Execution != spi.ExecutionPureNetworkIO` 的 `signal`/`judge`/`reflex`（如本地 ML `judge`、`nib_run_task` 或沙箱采集器）必须直接报 `[NERV005]` 诊断（`spi.ErrNibRequired` 语义，绝不静默降级）。
4. **`[NERV006]` 密钥零明文门禁**：强制所有凭证字段引用 `secret.<name>[.ref]` 路径或白名单结构化 `SecretRef` 对象，并对全配置（含 `Locals[*]`）静态字符串字面量做无误伤纵深密钥扫描。
5. **`[NERV007]` `gate.merge` 半格收敛门禁**：强制 `gate.merge` 每个槽位顶层为受控 6 半格函数之一，且 `latest_by_revision(rev, val)` 严格绑定单一 `on.<slot>`（禁止常量 `rev` 与跨槽混用）。

- **绝对禁止事项**：
  - **严禁**在本分片生成 `.nervplan` 或执行运行时求值（留给 `015`–`018`）；
  - **严禁**在 `ValidateOptions.NibEnabled == false` 时静默放行 `task` 或 `ExecutionComplexOffload` 原语；
  - **严禁**误拦 `judge.criteria = file("./skills/...")`（`[NERV004]` 不作用于 `judge` 块属性）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/diagnostics.go` | `lang` | `ValidateOptions`、`ValidatedModule`、`CheckStaticGates`（5 条独立规则函数满足 `funlen <= 80`）、`ValidateModule` 与 `FormatDiagnostics` |
| Create | `internal/lang/diagnostics_test.go` | `lang_test` | `[NERV001]`/`[NERV004]`/`[NERV005]`/`[NERV006]`/`[NERV007]` 全正反例、部分解码空安全与 5 探针对抗矩阵 `TestStaticGates_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 统一入口、部分错误空安全与类型签名

```go
type ValidateOptions struct {
	NibEnabled bool // false (默认): Step 1-3 零 nib 本地模式，对 task 与 ExecutionComplexOffload 严格 fail-closed
}

type ValidatedModule struct {
	Loaded    LoadedConfig
	Nerv      *NervBlock
	Providers []ProviderBlock
	External  ExternalBlocks
	Kernel    KernelBlocks
	Locals    map[string]hcl.Expression
	Symbols   *SymbolTable
}

func CheckStaticGates(mod ValidatedModule, opts ValidateOptions) hcl.Diagnostics
func ValidateModule(loaded LoadedConfig, reg *SchemaRegistry, opts ValidateOptions) (ValidatedModule, hcl.Diagnostics)
func FormatDiagnostics(diags hcl.Diagnostics) string // 防御拷贝 slices.Clone 后按 (File, Line, Col, Summary) 排序，安全处理 d.Subject == nil
```

- `ValidateModule` 执行与部分错误安全契约：
  1. 依次执行 `DecodeNervBlocks`、`DecodeProviderBlocks`、`DecodeExternalBlocks`、`DecodeKernelBlocks`、`DecodeLocals`，并拒绝未识别顶层块类型（放行 `golden` 原生 `variable`/`local`/`locals`）；
  2. 若步骤 1 的解码诊断 `HasErrors()`：**跳过** `BuildSymbolTable` 与 `CheckTypeAndAnswerGates`（避免残缺块导致级联假错或空指针），但仍执行空指针安全的 `CheckStaticGates`；若步骤 1 无错，则完整执行 `BuildSymbolTable` → `CheckTypeAndAnswerGates` → `CheckStaticGates`；
  3. `CheckStaticGates` 对所有指针与 `hcl.Expression` 字段（`Nerv`/`GC`/`Require`/`Symbols`/`OnExpr`/`WhileExpr` 等）执行显式 `nil` 守卫；
  4. `FormatDiagnostics` 与 `ValidateModule` 排序均先 `slices.Clone(diags)`（严禁原地篡改调用方切片），当 `d.Subject == nil` 时格式化为 `<unknown>:0:0: <Summary>: <Detail>`（零 panic）。

### 3.2 五条静态门禁精确判定规则

1. **`[NERV001]` 模型版本锁定**：
   - 检查每个非空 `ProviderBlock.Model` 与每个非空 `ExternalBlocks.Judges[i].Model`：小写归一化后匹配 `m == "latest"`、后缀 `-latest`/`@latest`/`:latest`/`-nightly`/`-canary`/`-preview` 或含 `*` → 报 `[NERV001]`；
   - 非 LLM provider（如 `provider "github"`）允许不填 `model`；但**每个 `judge` 块**必须能解析到非空模型（自身 `Judge.Model` 或其按 `Judge.Provider == ProviderBlock.Address()` 匹配到的 `ProviderBlock.Model`），若两者皆空（或未声明绑定 provider）→ 在 `Judge.Range` 报 `[NERV001]`。
2. **`[NERV004]` Speed 0 纯洁性**：
   - 范围：每个 `GateBlock` 的全部表达式（`OnSlots[].KeyExpr`/`WhenExpr`、`Merge[*]`、`Derived[*]`、`GC.WhenExpr`）、每个 `TimeoutBlock.WhileExpr`、每个 `NeuronBlock`（`Inputs[].KeyExpr`/`ScoreExpr`/`WhenExpr`/`EvidenceKeyExpr`、`Emits[].Attrs[*]`）以及 `Locals[*]`（按排序键遍历）；
   - 通过 `hclsyntax.Walk` 递归检查所有 `*hclsyntax.FunctionCallExpr`，小写函数名命中 `{"timestamp","plantimestamp","now","time_now","uuid","uuidv4","env","file","filebase64","fileset","templatefile"}` 或前缀 `"random"` / `"http"` → 报 `[NERV004]`。
3. **`[NERV005]` `task` 约束与无 `nib` Fail-Closed**：
   - 对每个 `task` 块：若 `TimeoutSet && Timeout > 120*time.Second`（或未设置 `Timeout` 且 `Schema.MaxTimeout > 120*time.Second`）→ 报 `[NERV005]`；
   - 若 `!opts.NibEnabled`：
     - 任意 `task` 块 → 报 `[NERV005]`（注明 `spi.ErrNibRequired`）；
     - 任意 `signal`/`judge`/`reflex` 块若 `spi.RequireLocalSafe(b.Schema.Execution) != nil` → 报 `[NERV005]`。
4. **`[NERV006]` 密钥零明文**：
   - **凭证字段强制引用**：
     - 对 `ProviderBlock.Attributes`（跳过 `alias`/`model`/`transport`）中键名小写含 `token`/`secret`/`password`/`credential`/`api_key`/`pat` 或以 `_ref` 结尾的属性，以及 `ExternalBlock.Attrs` 中 `AttrSchema.SecretRef == true` 的属性：
       - 允许严格静态遍历：`TraverseRoot{"secret"}` + `TraverseAttr{非空白名}` + 可选 `TraverseAttr{"ref"}`（拒绝 `secret.foo.bar` 或 `secret["foo"]`）；
       - 允许 `secret_refs` 列表元素为静态对象，且键**严格受限于白名单 `{"name", "source", "scope"}`**（其中 `name` 与 `source` 必须为非空白静态字符串，兼容 v2.3 §5.5 且彻底拦截 `{ name = "x", token = "raw" }`）；
       - 其余静态字符串、模板插值或内联常量一律报 `[NERV006]`！
   - **纵深扫描（防重复报 & 防 `"sk-"` 误伤）**：在所有块属性 **与 `Locals[*]`** 上经 `hclsyntax.Walk` **仅检查 `*hclsyntax.LiteralValueExpr` 字符串节点一次**（不同时检查外层 `*hclsyntax.TemplateExpr`，杜绝重复诊断）：对明确标记 `"ghp_"`、`"github_pat_"`、`"AKIA"`、`"-----BEGIN "` 执行子串匹配（捕获 `"Authorization: Bearer ghp_..."`），对 `sk-` 采用边界感知正则 `(?i)(^|[^a-z0-9_-])sk-[a-z0-9]{16,}`（防止误伤 `"task-123"`/`"disk-full"`）。
5. **`[NERV007]` `gate.merge` 半格收敛**：
   - 遍历每个 `GateBlock.Merge`（按排序槽位名）：剥离外层 `*hclsyntax.ParenthesesExpr` 后，顶层必须是 `*hclsyntax.FunctionCallExpr`，且函数名属于 `{"max_time", "min_time", "max", "min", "set_union", "latest_by_revision"}` 且至少 1 个参数；否则报 `[NERV007]`；
   - 对 `latest_by_revision(rev, val)`：要求恰好 2 个参数；提取 `rev` 中引用的不同 `on.<slot>` 集合，**必须恰好为 1 个槽位 `slotA`**（拒绝常量 `1` 与跨槽 `on.pr.seq + on.ci.seq`），且 `val` 中出现的全部 `on.<slot>` 引用（0..N，允许 `on.sync.state == "OPEN"`）**必须全部属于 `slotA`**（拒绝跨槽混用 `latest_by_revision(on.pr.seq, on.ci.head_sha)`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/diagnostics_test.go`（含核心单测与 `TestStaticGates_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **端到端 `ValidateModule` 正例**：
   - `NibEnabled: false` 下，v2.3 §5.3（`pr_auto_merge` + `github_merge_pr`）与 §5.6（`watch_207` + `start_slice_208` + `retire`）零诊断通过；普通字符串 `"task-123"`/`"disk-full"` 零误报；
   - `NibEnabled: true` 下，含 `task`（`90s`）、`judge`（绑定已锁模型 provider + `criteria = file(...)`）与 `reflex "nib_run_task"`（含 v2.3 §5.5 `secret_refs` 白名单对象）零诊断通过。
2. **五条门禁全反例矩阵**：
   - `[NERV001]`：浮动别名 `"jev-latest"`/`"foo-preview"`，以及 `judge` 自身与绑定 `provider` 均未指定 `model` → `[NERV001]`；
   - `[NERV004]`：`gate.derived` / `timeout.while` / `neuron.input` / `locals` 中嵌套调用 `timestamp()`/`uuid()`/`file("a")` → `[NERV004]`；`judge.criteria = file(...)` 不误报；
   - `[NERV005]`：`task` `timeout = "121s"` 必报 `[NERV005]`；`NibEnabled: false` 时 `task`（`90s`）、本地 ML `judge` 与 `reflex "nib_run_task"` 均 fail-closed 报 `[NERV005]`；
   - `[NERV006]`：`token_ref = "plain"`、`secret.foo.bar`、`secret["foo"]`、`secret_refs` 含白名单外键 `{ name="x", source="Y", token="raw" }`、嵌入 `"Bearer ghp_123456"`、`locals { k = "ghp_123" }`、真实形态 `"sk-abcdef1234567890"` 均报 `[NERV006]`（且无重复诊断）；
   - `[NERV007]`：裸覆写 `title = on.sync.title`、三元表达式、未知函数、`latest_by_revision(1, on.sync.title)`、跨槽 `latest_by_revision(on.pr.seq, on.ci.head_sha)` 均报 `[NERV007]`。
3. **部分解码空安全与 `FormatDiagnostics`（Probe 3 & 4）**：
   - 输入含解码错误的残缺配置（`reg == nil` 触发无 `Subject` 诊断、缺 `on` 导致 `OnExpr == nil`），验证 `ValidateModule` 与 `FormatDiagnostics` 零 panic、不修改原切片、多次运行顺序 100% 一致。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
