# 分片 013a：`internal/lang` `DecodeLocals`、符号表、6 类 `EvalScope` 与静态类型/污点推导

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §2.4 & §5，以及 [010](./010-lang-loader-and-golden-registry.md)–[012](./012-lang-kernel-primitive-blocks.md)。
> **前置依赖**：分片 `010`（含 `BlockSchema.OutputAnswers` / `DynamicAnswerAttr`）、`011`（`ExternalBlocks`）、`012`（`KernelBlocks`）。
> **工作量预算**：`C=3, B=2, L=0 (0 LOC), S=3, G=0 => SWU=8`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片专注构建 `internal/lang/types.go` 的**符号表、6 类上下文作用域（`EvalScope`）与 HCL AST 静态类型/污点推导引擎**（把 `OverrideFunctions` 与 `[NERV002]`/`[NERV003]` 门禁留给 `013b`）：

1. **`DecodeLocals(blocks []*golden.HclBlock)`**：从 `010` `golden.AsHclBlocks` 归一化后的 `local` / `locals` 块中提取全模块 `map[string]hcl.Expression`，拒绝重复 local 名、非法标签与非法嵌套子块。
2. **`SymbolTable` 与循环检测**：登记全部 `signal`/`judge`（含 `OutputAnswers` 与 `DynamicAnswerAttr` 如 `questions` 的静态键提取）/`task`/`reflex`/`gate`/`timeout`/`neuron` 与 `locals`，对 `locals` 及每个 `gate.derived` 引脚图执行拓扑排序与环检测（防栈溢出）。
3. **6 类 `EvalScope`、统一寻址与 AST 类型/污点推导**：冻结 `Event`/`State`/`Result`/`Scalar` 与 `SourceSignals`/`AnswerKind` 传播规则，覆盖 `gate.merge`（`on.<slot>.<field>`）、`gate.derived`/`gc.when`（裸 `<merge_slot>`/`<derived_pin>`）以及 `timeout`/`reflex` 的 `gate` 主键继承规则。

- **绝对禁止事项**：
  - **严禁**在本分片实现 `OverrideFunctions()` 或 `[NERV002]`/`[NERV003]` 全量门禁检查（留给 `013b`）；
  - **严禁**硬编码任何具体插件名（所有 `judge` 答案族均从 `010` `BlockSchema` 元数据读取）；
  - **严禁**放行未知根命名空间（如 v2.3 §5.4 的 `erya.story[...]` 世界模型绑定留给 Step 6，Step 1–5 对未知根命名空间必须 fail-closed 报错）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/types.go` | `lang` | `LifecycleKind`、`StaticType`、`EvalScope`、`SymbolTable`、`DecodeLocals`、`BuildSymbolTable`、`InferExpr`（拆小函数满足 `funlen <= 80`） |
| Create | `internal/lang/types_test.go` | `lang_test` | `DecodeLocals`、6 类 `EvalScope`、`gate.merge`/`derived` 作用域、环检测、静态污点传播与 5 探针对抗矩阵 `TestLangTypes_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `DecodeLocals` 与核心类型

```go
type LifecycleKind string
const (
	LifecycleScalar LifecycleKind = "SCALAR"
	LifecycleEvent  LifecycleKind = "EVENT"
	LifecycleState  LifecycleKind = "STATE"
	LifecycleResult LifecycleKind = "RESULT"
)

type StaticType struct {
	Lifecycle     LifecycleKind
	Answer        AnswerKind // 来自 010 schema_registry.go
	CtyType       cty.Type
	SourceSignals []string // 排序去重的 signal 地址依赖集
}

func DecodeLocals(blocks []*golden.HclBlock) (map[string]hcl.Expression, hcl.Diagnostics)
```

- `DecodeLocals`：兼容 `golden.AsHclBlocks` 拆分后的 `local` 块与原始 `locals` 块；校验无标签、无嵌套块；按确定性顺序提取每个属性，遇到跨文件/跨块重复 `local` 名报带 `Range` 的诊断错误。

### 3.2 `BuildSymbolTable` 与 6 类 `EvalScope` 冻结表

- `BuildSymbolTable(ext ExternalBlocks, kern KernelBlocks, locals map[string]hcl.Expression) (*SymbolTable, hcl.Diagnostics)`：
  1. 登记所有 `signal.<type>.<name>`（`LifecycleEvent`，`SourceSignals = [addr]`）、`judge.<type>.<name>`（`.completed` 为 `LifecycleEvent`；`.answer` 及 `Schema.OutputAnswers` 字段为 `LifecycleResult` + 对应 `AnswerKind`；若 `Schema.DynamicAnswerAttr != ""`，将 `judge.Attrs[DynamicAnswerAttr]` 解析为静态 `*hclsyntax.ObjectConsExpr`，为每个静态键注册 `LifecycleResult` + `Schema.DynamicAnswerKind`，非静态键 fail-closed 报错）、`task.<type>.<name>.succeeded`（`LifecycleEvent`）、`reflex.<type>.<name>.succeeded`（`LifecycleEvent`）；
  2. 登记所有 `gate.<name>`（`merge` 槽位与 `derived` 引脚均为 `LifecycleState`；对 `derived` 做拓扑排序与环检测）、`timeout.<name>`（通过分析 `while` 表达式确定其绑定的唯一无索引 `gate.<g>` 与 `KeyType`，若 `while` 引用多个不同无索引 `gate` 报错；`.expired` 为 `LifecycleEvent`）、`neuron.<name>`（`.fired["<emit>"]` 为 `LifecycleEvent`，校验 `<emit>` 存在）；
  3. 对 `locals` 按依赖图拓扑排序（检测循环引用报诊断），逐项推导并缓存 `StaticType`（含传播 `SourceSignals` 与 `AnswerKind`）。
- **冻结 6 类触发源 `EvalScope` 矩阵**：
  | 触发源（`on` / 块上下文） | `self.key` | `self.event` | `self.result` | 无索引 `gate.<g>.<f>` 许可 |
  | :--- | :--- | :--- | :--- | :--- |
  | `signal.<type>.<name>` | 无 | 绑定该 signal 输出（`Event`） | 无 | 禁止（须显式 `gate.<g>[expr].<f>`） |
  | `judge.<type>.<name>.completed` | 继承上游（如有） | 绑定上游触发事件（如 `self.event.number`） | 绑定该 judge 输出（含 `DynamicAnswerAttr` 键，带 `AnswerKind`） | 仅当上游已绑定 `<g>` 时允许 |
  | `task.<type>.<name>.succeeded` | 继承上游（如有） | 绑定上游触发事件 | 绑定该 task `Outputs` | 仅当上游已绑定 `<g>` 时允许（v2.3 §5.1 须显式 `gate.issue_tracker[...]`） |
  | `reflex.<type>.<name>.succeeded` | 继承上游（如有） | 绑定该 reflex 回执 `Outputs`（如 `run_id`） | 无 | 仅当上游已绑定 `<g>` 时允许 |
  | `rising/falling/changed(gate.<g>.<f>)` 或 `timeout.<t>.expired`（绑定 `<g>`） | 绑定 `<g>.KeyBy` | `timeout` 绑定 `{elapsed: string}` | 无 | **允许无索引访问 `gate.<g>.*`**；访问其他 `gate.<h>` 须显式 `[expr]` |
  | `neuron.<n>.fired["<emit>"]` | 绑定 `<n>.KeyBy` | 绑定 `neuron.Emits["<emit>"].Attrs` 字段 | 无 | 禁止（须显式 `[expr]`） |
- **三个专用子作用域**：
  - `gate.merge`：绑定 `on.<slot>.<field>` 至对应 `gate.OnSlots[slot].FromExpr` 的事件/结果类型（未知 `<slot>` 报错）；禁止直接裸引用 `signal.*`；
  - `gate.derived` & `gate.gc.when`：绑定本 `gate` 全部裸 `<merge_slot>` 与 `<derived_pin>` 标识符为 `LifecycleState`，禁止 `self.*` 与 `on.*`；
  - 统一寻址规则：遇到 `gate.<name>.on_true.*` 伪属性立即报错提示使用 `rising(gate.<name>.<field>)`；支持标准 HCL/内置纯函数（`contains`/`can`/`regex`/`file`/`jsonencode`/`max_time`/`min_time`/`max`/`min`/`set_union`/`latest_by_revision`）以及 `013b` 边沿/拆包函数的返回类型推导（函数纯度与半格校验留给 `014`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/types_test.go`（含核心单测与 `TestLangTypes_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **`DecodeLocals` 正反例**：跨文件合并 `locals`、重复 `local` 名报错、带标签/嵌套块报错。
2. **6 类 `EvalScope` 与 `gate` 作用域全覆盖**：
   - 验证 `judge.completed` 同时访问 `self.event.*` 与 `self.result.<question_key>`（带 `AnswerProb`）；
   - 验证 `timeout` `while = gate.sofa_run_sla.in_progress` 建立主键绑定，下游 `on = timeout.sofa_delivery_overdue.expired` 允许无索引 `gate.sofa_run_sla.issue_number` 与 `self.event.elapsed`；
   - 验证 `task.succeeded` 下游无索引访问 `gate.issue_tracker.open` 报错、显式 `gate.issue_tracker[self.result.issue_number].open` 通过；
   - 验证 `gate.merge` 的 `on.<slot>.<field>` 与 `gate.derived` / `gc.when` 的裸引脚引用正常推导，未知 `<slot>` 与 `derived` 环依赖报错；
   - 验证 `locals` 环依赖报错（无栈溢出）、`gate.x.on_true.y` 报错、未知根命名空间（如 `erya.story[self.key].retracted`）在 Step 1–4 fail-closed 报错。
3. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
