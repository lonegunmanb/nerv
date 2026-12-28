# 分片 013b：`internal/lang` `OverrideFunctions` 边沿/拆包函数与 `[NERV002]`/`[NERV003]` 静态门禁

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §2.4 & §5，以及 [013a-lang-symbol-table-and-type-inference.md](./013a-lang-symbol-table-and-type-inference.md)。
> **前置依赖**：分片 `013a`（`SymbolTable`、`EvalScope`、`InferExpr`）。
> **工作量预算**：`C=3, B=2, L=0 (0 LOC), S=3, G=0 => SWU=8`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片基于 `013a` 的符号表与静态类型推导，交付挂载到 `golden.BaseConfig.OverrideFunctions` 的 **7 个核心内置函数**，并落地两条核心静态语义门禁 **`[NERV002]`** 与 **`[NERV003]`**：

1. **`OverrideFunctions()`（`functions.go`）**：实现 3 个边沿函数（`rising`、`falling`、`changed`）与 4 个概率/分值胶囊拆包函数（`prob_above`、`band_noul`、`match_answer`、`score_above`），可直接传入 `010` `NewBaseConfig`。
2. **`[NERV002]` 生命周期隔离与跨 `signal` 门禁**：拦截 `State` 未经边沿函数直连 `on`、`Event` 传入 `while`/`condition`/`gc.when`、对非 `State` 或非布尔 `State` 误调 `rising`/`falling`、以及任何未经过 `gate.merge` 的直接跨 `signal` 运算（含经 `locals` 间接绕过与 `on` ∪ `when`/属性跨 `signal` 混用）。
3. **`[NERV003]` `Answer` 概率胶囊强制拆包门禁**：拦截未拆包的 `AnswerProb`/`AnswerClass`/`AnswerScore` 逃逸到布尔/比较/算术/插值/动作属性（含经 `locals` 间接绕过），强制 `match_answer` 使用静态对象字面量 `cases` 且必须显式声明 `"uncertain"` 分支，校验阈值范围 `[0, 1]` 与 `AnswerKind` 精准匹配。

- **绝对禁止事项**：
  - **严禁**在本分片实现 `[NERV001]`/`[NERV004]`/`[NERV005]`/`[NERV006]`/`[NERV007]`（留给 `014`）；
  - **严禁**对 `gate.merge` 内部合法聚合多路 `on.<slot>` 信号误报 `[NERV002]`（`gate.merge` 是显式半格汇合边界！）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/functions.go` | `lang` | `OverrideFunctions()` 与 `CheckTypeAndAnswerGates(sym, nerv, ext, kern, locals)`（拆小函数满足 `funlen <= 80`） |
| Create | `internal/lang/functions_test.go` | `lang_test` | 7 个内置函数校验、`[NERV002]`/`[NERV003]` 全正反例矩阵与 5 探针对抗测试 `TestLangGates002003_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `OverrideFunctions() map[string]function.Function`

返回新 map（防调用方篡改）包含 7 个函数：
- 边沿转换函数：
  - `rising(state_bool)`、`falling(state_bool)`：静态分析要求参数为 `LifecycleState` 且静态已知类型时必须为 `cty.Bool`（如 `rising(gate.pr.head_sha)` 为 `cty.String` 触发 `[NERV002]`），输出提升为 `LifecycleEvent`；
  - `changed(state_val)`：接受任意 `LifecycleState`（不限布尔），输出提升为 `LifecycleEvent`。
- 胶囊拆包函数（输出均为 `LifecycleScalar`）：
  - `prob_above(answer, threshold)`：第 1 参数必须 `AnswerProb`，`threshold` 须为静态数值且 `0 <= threshold <= 1`，返回 `cty.Bool`；
  - `band_noul(answer, low, high)`：第 1 参数必须 `AnswerProb`，`0 <= low < high <= 1`，返回 `cty.String`（`"yes"`/`"no"`/`"uncertain"`）；
  - `match_answer(answer, opts, cases)`：第 1 参数必须 `AnswerClass`；`opts` 为对象（若含 `min_prob` 须为 `[0, 1]` 静态数值）；`cases` **必须为静态 `*hclsyntax.ObjectConsExpr`**（防动态对象绕过）且**必须显式包含 `"uncertain"` 键**；`cases` 参数与返回类型使用 `cty.DynamicPseudoType` 以兼容字符串/数字/对象分支值；
  - `score_above(answer, threshold)`：第 1 参数必须 `AnswerScore`，`threshold` 须为有限静态 `cty.Number`，返回 `cty.Bool`（彻底打通 `AnswerScore` 拆包闭环）。

### 3.2 `CheckTypeAndAnswerGates(sym *SymbolTable, nerv *NervBlock, ext ExternalBlocks, kern KernelBlocks, locals map[string]hcl.Expression) hcl.Diagnostics`

- 所有诊断按确定性块/字段排序输出，`Summary` 分别以 `[NERV002]` 或 `[NERV003]` 开头：
- **`[NERV002]` 规则清单**：
  1. `on` 槽（`judge.on`、`task.on`、`reflex.on`、`nerv.retire.on`、`gate.on.from`、`neuron.input.from`）：必须为 `LifecycleEvent`（直接传 `State` 或衍生布尔 `local` 如 `on = local.authorized` 均触发 `[NERV002]`）；
  2. `while` / `require.condition` / `gc.when`：禁止 `LifecycleEvent` 且禁止携带非空 `SourceSignals` 的信号衍生 `local`（防止瞬时事件伪装成持久电平）；
  3. `rising`/`falling` 仅接受 `LifecycleState`（且静态已知非布尔时报错）；`changed` 仅接受 `LifecycleState`；
  4. `require.unchanged` 每项必须为 `LifecycleState`；
  5. **跨 `signal` 拦截（豁免 `gate.merge`）**：
     - 任意 `gate.merge` 之外的表达式若 `len(SourceSignals) > 1`，触发 `[NERV002]`；
     - 块级联检：若某块（`judge`/`task`/`reflex`/`retire`/`gate.on`/`neuron.input`）的 `on`/`from` 依赖 `signal.A`，而其 `when` 或业务属性表达式依赖 `signal.B`（两者 `SourceSignals` 并集大小 `> 1`），同样触发 `[NERV002]`！
- **`[NERV003]` 规则清单**：
  1. 任意 `AnswerKind != AnswerNone` 的表达式**只能**作为对应拆包函数第 1 参数或赋给 `local`（并继续传递 `AnswerKind`）；在任何其他位置使用（`when`/`condition`/逻辑/比较/算术/插值/动作属性）立即报 `[NERV003]`；
  2. 拆包函数 `AnswerKind` 错配（如 `prob_above` 传 `AnswerClass`、`match_answer` 传 `AnswerProb`、`score_above` 传 `AnswerProb`）、`match_answer` 缺 `"uncertain"` 或 `cases` 非静态对象字面量、`min_prob`/`threshold`/`low`/`high` 越界均报 `[NERV003]`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/functions_test.go`（含核心单测与 `TestLangGates002003_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **正例全场景**：`on = rising(gate.pr_auto_merge.ready)`、`on = changed(gate.pr.head_sha)`、`gate.merge` 合法聚合 4 路 `on.<slot>`（v2.3 §5.5 `supplier_order` 不误报 `[NERV002]`！）、`prob_above`、`band_noul`、`match_answer`（含 `"uncertain"`）、`score_above` 均零诊断通过。
2. **`[NERV002]` 全反例与对抗矩阵**：
   - `on = gate.pr.ready`、`on = local.authorized`、`while = signal.a.x`、`while = local.from_signal`、`rising(signal.a.x)`、`rising(gate.pr.head_sha)`（非布尔 `State`）、`require.unchanged = [signal.a.x.id]`；
   - 直接跨 `signal`、`locals` 间接跨 `signal`、`on = signal.a.x` 搭配 `when = local.from_signal_b`（`on`∪`when` 跨 `signal` 对抗）→ 全部精准报 `[NERV002]`。
3. **`[NERV003]` 全反例与对抗矩阵**：
   - 裸用 `AnswerProb`/`AnswerClass`/`AnswerScore`（直接与经 `locals` 间接绕过）；
   - `match_answer` 缺 `"uncertain"`、动态变量作 `cases`、`min_prob = 1.2`；
   - `prob_above` 传 `AnswerClass` 或 `threshold = -0.1`、`band_noul` `low >= high`、`score_above` 传 `AnswerProb` → 全部精准报 `[NERV003]`。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
