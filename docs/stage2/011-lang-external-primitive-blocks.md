# 分片 011：`internal/lang` 四大外部插件块（`signal` / `judge` / `task` / `reflex`）解码与强类型 Schema 校验

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §2.5 & §5，以及 [010-lang-loader-and-golden-registry.md](./010-lang-loader-and-golden-registry.md)。
> **前置依赖**：分片 `010`（`loader.go`、`schema_registry.go`、`block_header.go`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=4, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `internal/lang/` 中实现 `4 + 3` 双层原语架构中的**四大外部插件块**（双标签 `<block> "<provider>_<type>" "<name>"`）解码、Provider 绑定校验与基于 `SchemaRegistry` 的强类型属性校验：

1. **`signal "<provider>_<type>" "<name>"`**：解析 `provider`（可选）与插件业务属性（经 `SchemaRegistry` 校验），记录 `Schema.Execution` 与输出属性类型供 `013` 使用。
2. **`judge "<provider>_<type>" "<name>"`**：解析内核元属性 `on`（必填）、`when`（可选）、`provider`（可选）、`model`（可选，供 `014` `[NERV001]` 检查）与业务属性。
3. **`task "<provider>_<type>" "<name>"`**：解析内核元属性 `on`（必填）、`when`（可选）、`provider`（可选）、`timeout`（可选 duration 字符串字面量，解析并拒绝 `<= 0`；`> 120s` 留给 `014` `[NERV005]` 报错）与业务属性。
4. **`reflex "<provider>_<type>" "<name>"`**：严格落实 v2.3 §2.2——内核仅保留 `on`（必填）、`when`（可选）、`provider`（可选）与嵌套 `require { condition, unchanged }`（0 或 1 个块）四个元参数，其余业务属性直接按 `SchemaRegistry` 强类型校验（未在插件 Schema 中声明的弱类型 `params = {...}` 字典直接按未知属性拒绝！）。

- **绝对禁止事项**：
  - **严禁**过滤掉或禁止 `golden.MetaAttributeNames`（`for_each`/`depends_on`）与 `golden.MetaNestedBlockNames`（`precondition`/`dynamic`）；
  - **严禁**在本分片实现 `Event`/`State`/`Result` 类型推断（留给 `013`）或 `[NERV001]`–`[NERV007]` 规则（留给 `014`）；
  - **严禁**硬编码任何具体外部插件（如 GitHub/`sofa`/TypeSafe）的 Schema 到生产代码中（生产代码只认 `SchemaRegistry`）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/block_external.go` | `lang` | `RequireSpec`、`ExternalBlock`、`ExternalBlocks` 与 `DecodeExternalBlocks(blocks, providers, reg)`（按块拆小函数满足 `funlen <= 80`） |
| Create | `internal/lang/block_external_test.go` | `lang_test` | 四大块正例解码（覆盖 v2.3 §5.1–§5.6 样例）、Schema 缺失/未知属性/缺必填/Provider 别名绑定失败与 5 探针对抗矩阵 |

---

## 3. 保姆级实现细则

### 3.1 `internal/lang/block_external.go` 数据结构

```go
type RequireSpec struct {
	Condition hcl.Expression
	Unchanged []hcl.Expression // 来自 unchanged = [expr1, expr2, ...] 列表字面量拆解
	Range     hcl.Range
}

type ExternalBlock struct {
	Kind        BlockKind
	TypeName    string                    // 第 1 标签: "<provider>_<type>"
	Name        string                    // 第 2 标签: "<name>"
	Provider    string                    // 绑定后的规范地址: "provider.<p>" 或 "provider.<p>.<alias>"
	OnExpr      hcl.Expression            // judge/task/reflex 必填; signal 为 nil
	WhenExpr    hcl.Expression            // judge/task/reflex 可选
	Model       string                    // judge 可选模型覆盖字面量
	ModelRange  hcl.Range
	Timeout     time.Duration             // task 可选超时 (0 表示未显式指定)
	TimeoutSet  bool
	TimeoutRange hcl.Range
	Require     *RequireSpec              // 仅 reflex 允许
	Attrs       map[string]hcl.Expression // 通过 Schema 校验后的业务属性原始表达式
	Schema      BlockSchema               // 命中的只读 Schema 快照
	Range       hcl.Range
}

func (b ExternalBlock) Address() string // "<kind>.<type>.<name>"

type ExternalBlocks struct {
	Signals  []ExternalBlock
	Judges   []ExternalBlock
	Tasks    []ExternalBlock
	Reflexes []ExternalBlock
}
```

### 3.2 `DecodeExternalBlocks(blocks []*golden.HclBlock, providers []ProviderBlock, reg *SchemaRegistry) (ExternalBlocks, hcl.Diagnostics)`

对 `blocks` 中 `b.Type` 属于 `{"signal", "judge", "task", "reflex"}` 的每个块依次执行：

1. **标签与地址唯一性校验**：
   - 必须 `len(b.Labels) == 2`，且 `TypeName`、`Name` 经 `strings.TrimSpace` 非空；
   - `Address()`（`<kind>.<type>.<name>`）在全局 `ExternalBlocks` 内必须唯一，重复报带 `Range` 的 `hcl.Diagnostic` 错误。
2. **Schema 查询**：
   - 若 `reg == nil` 返回诊断错误；调用 `reg.Lookup(kind, typeName)`，未注册时直接报明确错误（`unknown <kind> type "<typeName>"`）。
3. **Provider 绑定解析**：
   - 经 `ProviderFromType(typeName)` 得到默认 provider 名 `pName`；
   - 若未写 `provider` 属性，默认绑定地址为 `"provider." + pName`；
   - 若显式写了 `provider = <traversal>`：通过 `hcl.AbsTraversalForExpr` 解析静态路径，校验 `trav[0]` 必须为 `hcl.TraverseRoot{Name: "provider"}` 且后续段均为 `hcl.TraverseAttr`（拒绝 `provider.github[0]` 索引访问），仅允许 2 段（`provider.<name>`）或 3 段（`provider.<name>.<alias>`），且 `<name>` 必须等于 `pName`（跨 provider 混绑如给 `github_issue_comment` 绑 `provider.sofa` 立即报错！）；
   - **任何显式 3 段别名**（`provider.<name>.<alias>`）**无论 `len(providers)` 是否为 0**，都必须在 `providers` 中找到匹配 `Address()` 的 `ProviderBlock`，找不到即报错；2 段默认绑定允许在未显式写 `provider` 块时由运行时注入（与 v2.3 §5.6 场景六零 `provider` 块写法兼容）。
4. **内核元属性与 `require` 块解析**：
   - 先跳过所有 `golden.MetaAttributeNames`（`for_each`/`depends_on`）与 `golden.MetaNestedBlockNames`（`precondition`/`dynamic`）；
   - `signal`：禁止 `on`/`when` 与**所有非元嵌套块**；
   - `judge`：`on` 必填、`when` 可选、`model` 可选（须非空白静态字符串字面量）；禁止**所有非元嵌套块**；
   - `task`：`on` 必填、`when` 可选、`timeout` 可选（须非空白静态字符串字面量且 `time.ParseDuration` 成功且 `> 0`）；禁止**所有非元嵌套块**；
   - `reflex`：`on` 必填、`when` 可选；仅允许 0 或 1 个 `require` 嵌套块，禁止所有其他非元嵌套块；`require` 块必须 `len(labels) == 0`，内部跳过 `golden.MetaAttributeNames`/`golden.MetaNestedBlockNames` 后仅允许 `condition` 与 `unchanged` 两个属性并**拒绝所有未知属性与未知嵌套块**，其中 `unchanged` 必须为静态列表字面量 `*hclsyntax.TupleConsExpr` 且至少含 1 项，`condition` 与 `unchanged` 不可同时为空。
5. **业务属性强类型 Schema 校验**：
   - 剩余属性逐项比对 `schema.Attributes`：未在 Schema 声明的属性（包括未声明的 `params = {...}` 字典）立即报 `unknown attribute` 诊断；
   - 检查 `schema.Attributes` 中所有 `Required == true` 的属性均已提供（缺失报 `missing required attribute` 诊断；注意 HCL/`golden` 的 `dynamic` 仅生成嵌套块，不能替代顶层必填属性）；
   - 对纯静态字面量表达式（`len(expr.Variables()) == 0` 且**经 `val, diags := expr.Value(nil)` 无错求值**）立即做 `cty` 类型兼容性校验（`convert.Convert(val, attrSchema.Type)` 失败即报错，且 `Required == true` 时拒绝静态 `val.IsNull()`）；若 `expr.Value(nil)` 因包含函数调用（如 v2.3 §5.1 的 `criteria = file(...)` 或 `jsonencode(...)`）产生 `nil`-context 报错，**绝不误报**，直接保留原始 `hcl.Expression` 交由 `013` 在完整 `EvalContext` 下求值/校验。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/block_external_test.go`（含核心单测与 `TestExternalBlocks_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **四大块完整正例（对齐 v2.3 §5.1–§5.6）**：
   - 使用测试注册表注册 `github_issue_event`、`sofa_run_event`（空体 `signal "sofa_run_event" "run_status" {}`）、`typesafe_choice`（含零变量函数调用 `criteria = file("./skills/triage-criteria/SKILL.md")`）、`github_skill_draft`、`github_issue_comment`、`github_merge_pr`，解码完整 HCL 片段，断言 `ExternalBlocks` 各字段、`Address()`、`Provider` 默认/别名绑定、`Require.Condition` 与 `Require.Unchanged`、`Task.Timeout`、`Judge.Model` 100% 精准。
2. **强类型 Schema 拒绝与废除弱类型 `params`（Probe 2 & 3）**：
   - 未注册类型报错；缺必填属性或给必填属性传静态 `null` 报错；多写未知属性（如在 `reflex` 中写未声明的 `params = { a = 1 }`）报错；静态字面量类型不匹配报错；
   - 含动态引用的属性（如 `issue_number = self.event.number`）与零变量函数调用（`file(...)`、`jsonencode(...)`）合法保留 `hcl.Expression` 不误报。
3. **Provider 绑定与元块边界（Probe 1 & 2）**：
   - 跨 provider 混绑（`github_*` 绑 `provider.sofa`）、索引路径（`provider.github[0]`）报错；`len(providers) == 0` 时显式 3 段别名 `provider.github.secondary` 仍必须报错；无 `provider` 块时默认 2 段绑定放行；
   - `signal` 误写 `on` 或未知嵌套块、`task` 写未知嵌套块或 `timeout = "-5s"`/`"bad"`、`reflex` 写空 `require {}`、双 `require` 块、`require` 内未知属性或未知嵌套块、`unchanged = "not-a-list"`、重复 `Address()` 均报错；
   - 在块内使用 `golden` 原生 `for_each`/`depends_on`/`dynamic` 正常放行不误报未知属性/子块。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`（`funlen <= 80`、`gocognit <= 30`、`deadcode -test`）。
