# 分片 022：`internal/replay/eval.go` `CompiledPlan` 纯确定性 Speed 0 表达式求值器

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1–§2.5 & §5.2–§5.5、[../stage2/013a-lang-symbol-table-and-type-inference.md](../stage2/013a-lang-symbol-table-and-type-inference.md)、[../stage2/013b-lang-edge-functions-and-nerv002-003.md](../stage2/013b-lang-edge-functions-and-nerv002-003.md)、[../stage2/015-lang-plan-ir-and-nervplan-archive.md](../stage2/015-lang-plan-ir-and-nervplan-archive.md) 以及 [../stage2/016-domain-gate-lattice-and-kleene.md](../stage2/016-domain-gate-lattice-and-kleene.md)。
> **前置依赖**：Stage 2（`013a`/`013b`/`015` `internal/lang`、`016` `internal/actor/gate/domain`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片为 Stage 3 `ReplayHarness`（`023`）构建 **100% 离线、纯确定性、零副作用的 `CompiledPlan` 运行时表达式求值器**（`internal/replay/eval.go`），在构造期一次性预解析 `.nervplan` 中的全部表达式，并以 Kleene 三值逻辑与 6 种连接半格观测提取桥接 Stage 2 的 `gate/domain`、`timeout/domain` 与 `reflex/domain`：

1. **构造期一次性预解析与双拓扑排序（`NewExprEvaluator`）**：调用 `hclsyntax.ParseExpression` 预编译 `CompiledPlan` 全部非空表达式（`Locals`、`RetireRules`、`Gates`、`Timeouts`、`Reflexes`），在构造期分别对 `plan.Locals` 与每个 `gate.Derived` 执行确定性 Kahn 拓扑排序与环检测（有环立即 fail-closed），回放热路径零重复解析。
2. **Kleene 三值逻辑 AST 求值器（`EvalTriBool`）**：递归求值 `!` / `&&` / `||` / `?:` / 比较运算与 AST 级 `rising`/`falling`/`changed` 边沿拦截；精确区分**字面量 `null` 判空谓词**（`expr == null` / `expr != null`）与**值比较/序比较**（任一操作数为 `null`/未知返回 `TriUnknown`），绝不破坏 v2.3 §5.2/§5.3/§5.5 的 `!= null` 规则，也不把证据未齐静默强转为 `false`。
3. **多参半格观测提取、裸变量 `gate.derived` 作用域与 `require.unchanged` 摘要**：完整支持 `gate.merge` 多参数（`>= 1`）跨 `on.<slot>` 聚合与缺席槽位跳过、支持 `gate.derived` 裸变量 `<merge_slot>`/`<derived_pin>` 与非布尔中间引脚（如 `latest_incident_at = max_time(...)`）、支持空安全纯函数（`contains`/`max_time`/`min_time`/`max`/`min`/`set_union`/`can`/`regex`/`jsonencode`）与 7 个 `013b` 内置函数，以及 `EvalReflexRequire` 确定性 SHA-256 摘要。

- **绝对禁止事项**：
  - **严禁**调用 `time.Now()`、随机数、网络 I/O、磁盘 I/O 或导入任何 `nib` 包；
  - **严禁**将 `EventEnvelope.IngestedAt` 暴露给表达式（`buildHCLContext` 必须深层剥离 `"ingested_at"` 且绝不篡改调用方 map）；
  - **严禁**在本分片实现 JSONL 流加载、`FakeActionRunner` 或 `ReplayHarness` 编排循环（留给 `023`）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/replay/eval.go` | `replay` | `ExprEvaluator`、`EvalContext`、`GateSnapshot`、`NewExprEvaluator`、`EvalTriBool`、多参半格提取与全原语求值方法（拆小函数满足 `funlen <= 80`） |
| Create | `internal/replay/eval_test.go` | `replay_test` | Kleene 判空与未知态传播、6 半格多参提取、`gate.derived` 拓扑/非布尔引脚、双形态 `gate.*` 寻址、7 内置函数与 5 探针对抗矩阵 `TestExprEvaluator_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 核心数据结构、构造期预编译与 `cty` 映射（`internal/replay/eval.go`）

- **上下文结构体**（纯值/只读视图，绝不原地修改调用方 map）：
  ```go
  type GateSnapshot struct {
      Slots    map[string]gatedomain.SlotState
      Pins     map[string]gatedomain.TriBool
      Conflict bool
      Rising   map[string]bool // 本步新触发 rising 的布尔引脚
      Falling  map[string]bool
      Changed  map[string]bool
  }

  type EvalContext struct {
      SelfKey    string
      BoundGate  string                                // 当前绑定 gate 地址或名称（如 "gate.pr_auto_merge" 或 "pr_auto_merge"），用于未索引 gate.<bound>.<field>
      SelfEvent  map[string]any                        // 当前事件载荷与合法元数据（buildHCLContext 强制剥离 "ingested_at"）
      SelfResult map[string]any                        // 可选上游 judge/task 结果
      OnSlot     map[string]map[string]any             // gate.merge 期间到来的 on.<slot> 绑定
      Gates      map[string]map[string]GateSnapshot    // gateAddr -> canonicalKey -> snapshot
      EdgeMatch  map[string]bool                       // 显式边沿覆盖表（键格式 "<op>:<gateAddr>.<pin>"，如 "rising:gate.pr_auto_merge.ready"）
  }
  ```
- **`NewExprEvaluator(plan *lang.CompiledPlan) (*ExprEvaluator, error)`**：
  - 拒绝 `plan == nil`；预解析全部非空表达式并按地址建只读编译表；
  - 对 `plan.Locals` 与**每个 `gate.Derived`** 分别提取依赖边，执行确定性字典序 Kahn 拓扑排序与环检测（任意环立即 fail-closed 返回错误）；
  - 对每个 `gate.Merge[mergeSlot]`：剥离外层 `*hclsyntax.ParenthesesExpr`（对齐 `014`），校验其为 `*hclsyntax.FunctionCallExpr` 且函数名属 `{"max_time","min_time","max","min","set_union","latest_by_revision"}`——`latest_by_revision` 必须**恰好 2 参**，其余 5 种必须 **`>= 1` 参**（完整兼容 v2.3 §5.5 4 参 `set_union(...)` 与 `014` `[NERV007]`！）。
- **双形态 `gate.<name>` 寻址与 `SlotState` → `cty.Value` 确定性转换**：
  - `slotToCty(st gatedomain.SlotState) (cty.Value, error)`：
    - 若 `st.Conflict == true` → `cty.NullVal(cty.DynamicPseudoType)`（冲突槽位强制未知）；
    - `OpMaxTime`/`OpMinTime`：`TimeVal == nil` → `NullVal`，否则 UTC `time.RFC3339Nano` 字符串；
    - `OpMaxNumber`/`OpMinNumber`：`NumVal == nil` → `NullVal`，否则 `cty.NumberFloatVal(*st.NumVal)`；
    - `OpSetUnion`：`len(SetVal) == 0` → `cty.ListValEmpty(cty.String)`，否则有序 `cty.ListVal`；
    - `OpLatestByRevision`：`!HasRev || len(ValueJSON) == 0` → `NullVal`，否则经 `json.NewDecoder` + `UseNumber()` 解码为 `any` 再转 `cty.Value`（100% 保留 >53-bit 整数精度！）。
  - `gate.<name>` 作用域绑定：若 `name` 匹配 `ctx.BoundGate`（且 `ctx.SelfKey != ""`），直接绑定为该实例的 `GateSnapshot` 对象（合并 `Slots` 与 `Pins`，使未索引的 `gate.pr_auto_merge.ready` / `gate.sofa_run_sla.issue_number` 直接成立）；其他 `gate` 绑定为 `canonicalKey -> snapshotObj` 映射，并在 AST 索引求值时对数值下标（如 `gate.issue_tracker[123]`）自动转规范十进制字符串查找 `"123"`，使索引与未索引双形态 100% 共存！
  - `buildHCLContext` 复制 `SelfEvent` 时**强制剔除 `"ingested_at"` 键**（零副作用修改调用方 map）。

### 3.2 Kleene 三值逻辑、AST 边沿拦截与空安全纯函数

- **`EvalTriBool(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error)`**：
  - `*hclsyntax.ParenthesesExpr`：解包递归；
  - `*hclsyntax.UnaryOpExpr`（`!`）：`gatedomain.Not(eval(val))`；
  - `*hclsyntax.ConditionalExpr`（`cond ? a : b`）：先求值 `cond` → `TriUnknown` 直接返回 `TriUnknown`，`TriTrue` 求值 `a`，`TriFalse` 求值 `b`；
  - `*hclsyntax.FunctionCallExpr` 为 `rising` / `falling` / `changed` 时在 **AST 层直接拦截**：解析参数遍历路径（如 `gate.pr_auto_merge.ready` 提取 `gateAddr` + `pinName`），优先查 `ctx.EdgeMatch["<op>:<gateAddr>.<pin>"]`，否则查 `ctx.Gates[gateAddr][ctx.SelfKey].{Rising,Falling,Changed}[pinName]`（绝不丢失引脚身份！）；
  - `*hclsyntax.BinaryOpExpr`：
    - `&&`：`gatedomain.And(l, r)`；`||`：`gatedomain.Or(l, r)`；
    - **`==` / `!=` 字面量 `null` 判空特化**：若左或右操作数 AST 为字面量 `null`（剥括号后为 `*hclsyntax.LiteralValueExpr` 且 `Val.IsNull()`），对另一侧求值 `v`：若 `!v.IsKnown()` 返回 `TriUnknown`，否则 `==` 返回 `v.IsNull()` 对应 `TriTrue`/`TriFalse`（`!=` 取反），确保 `started_at != null && terminal_at == null` 与 `receipt_at == null` 100% 生效！
    - **非字面量 `null` 的 `==`/`!=` 与全部序比较（`<`/`<=`/`>`/`>=`）**：两侧求值为 `cty.Value`，任一为 `Null` 或 `!IsKnown()` 返回 **`gatedomain.TriUnknown`**；两侧均为合法 RFC3339 时间字符串时按 UTC `time.Time` 比较，否则按数值/字符串/布尔精确比较；
  - 其他表达式：调用 `expr.Value(hclCtx)`，`Null`/未知返回 `TriUnknown`，`cty.Bool` 映射为 `TriTrue`/`TriFalse`，非布尔标量 fail-closed 返回错误。
- **挂载于 `hcl.EvalContext.Functions` 的确定性空安全纯函数**：
  - 4 个概率/分值拆包函数（对齐 `013b`）：`prob_above(ans, thresh)`、`band_noul(ans, low, high)`、`match_answer(ans, opts, cases)`（含 `min_prob` 跌落与 `"uncertain"` 兜底）、`score_above(ans, thresh)`；
  - 空安全集合/半格/纯 HCL 函数（对齐 `013a` & v2.3 §5.3/§5.5）：`contains(list, elem)`（`list` 为 `null` 返回 `cty.NullVal(cty.Bool)` → `TriUnknown`）、`max_time`/`min_time`/`max`/`min`/`set_union`（忽略 `null` 参数；全为 `null` 时返回 `null` 或空列表）、`can`/`regex`/`jsonencode`。

### 3.3 面向 `023` `ReplayHarness` 的冻结求值入口

1. `EvalSlotKey(gateAddr, onSlotName string, ctx EvalContext) (string, error)`：求值 `PlanGateOnSlot.KeyExpr`；`cty.String` 须非空白（`strings.TrimSpace`），`cty.Number` 转精确十进制串（保留 >53-bit 整数，拒绝 `NaN`/`Inf`），`null` 或其他类型报错；
2. `EvalSlotWhen(gateAddr, onSlotName string, ctx EvalContext) (bool, error)`：`WhenExpr == ""` 返回 `true`；否则 `EvalTriBool == gatedomain.TriTrue`；
3. `EvalGateObservations(gateAddr string, ctx EvalContext) ([]gatedomain.SlotObservation, error)`：按 `gate.Merge` 键字典序遍历每个 `mergeSlot`；对参数表达式检查引用的 `on.<slot>` 是否存在于 `ctx.OnSlot`，**缺席参数静默跳过而非报错**；若该 `mergeSlot` 无任何已到达参数则不产出观测；对存在参数的 `mergeSlot` 归并产出合法 `gatedomain.SlotObservation`（`latest_by_revision` 校验非负整数 `Rev` 与规范 JSON `ValueJSON`）；
4. `BuildGateDerivedFunc(gateAddr string, baseCtx EvalContext, onErr func(error)) gatedomain.DerivedFunc`（`onErr` 允许 `nil`）：
   - 按 `013a` §3.2 绑定**裸变量 `<merge_slot>`**（来自入参 `slots`，未到达槽位为 `cty.NullVal`）与 `local.*`；
   - 按拓扑序求值全部 `gate.Derived`：对每个引脚，若可作为布尔/三值表达式（含比较/逻辑/`null`）求值则写入 `DerivedResult.Pins[pin]` 并绑定为裸变量（`TriTrue->true`/`TriFalse->false`/`TriUnknown->null`）；若为非布尔中间值（如时间戳 `latest_incident_at = max_time(delay_at, reship_at)`、字符串或数字），直接绑定裸变量供下游引脚引用而不报错；
   - `gate.GC == nil` 时 `DerivedResult.GCWhen = gatedomain.TriFalse`；否则按同一裸变量作用域调用 `EvalTriBool(gc.WhenExpr)`；
   - **任意求值报错时 fail-closed**：调用 `if onErr != nil { onErr(err) }`，并将**全部 `DerivedResult.Pins` 与 `DerivedResult.GCWhen` 一并降级为 `gatedomain.TriUnknown`**（同时阻断误放行与误 GC！）；
5. `EvalTimeoutWhile(timeoutAddr string, ctx EvalContext) (bool, error)`：仅 `EvalTriBool == TriTrue` 返回 `true`；
6. `EvalReflexWhen(reflexAddr string, ctx EvalContext) (bool, error)`：`WhenExpr == ""` 返回 `true`；否则 `EvalTriBool == TriTrue`；
7. `EvalReflexRequire(reflexAddr string, ctx EvalContext) (condMet bool, digests map[string]string, err error)`：`reflex.Require == nil` 返回 `(true, map[string]string{}, nil)`；否则求值 `Require.Condition`（空串为 `true`），并对每条 `exprStr := strings.TrimSpace(Require.Unchanged[i])` 求值→规范 JSON→`"sha256:" + hex` 写入 `digests[exprStr]`（键名精确匹配 `018` `RequireSnapshot.CurrentDigests`）；
8. `EvalReflexAttrs(reflexAddr string, ctx EvalContext) (map[string]any, error)`：按键字典序求值全部 `Reflex.Attrs`；
9. `EvalRetireWhen(ruleIdx int, ctx EvalContext) (bool, error)`：`ruleIdx` 越界报错；`WhenExpr == ""` 返回 `true`；否则 `EvalTriBool == TriTrue`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/replay/eval_test.go`（含核心单测与 `TestExprEvaluator_Adversarial`，顶部映射 Probe 1–5）：

1. **Kleene 判空特化、未知态传播与三元条件（Probe 1 & 3）**：
   - 验证 `missing_slot == null` → `TriTrue`、`missing_slot != null` → `TriFalse`、`started_at != null && terminal_at == null` 在 `started_at` 到达后为 `TriTrue`；
   - 验证 `missing_slot == "x"` → `TriUnknown`、`false && (missing_slot == "x")` → `TriFalse`、`true || (missing_slot == "x")` → `TriTrue`、`!(missing_slot == "x")` → `TriUnknown`、`(missing_slot == "x") ? true : false` → `TriUnknown`；
   - 验证 RFC3339 跨时区（`+08:00` vs `Z`）按 UTC 时间点比较。
2. **多参半格提取、`gate.derived` 裸变量/拓扑/非布尔引脚与 `BuildGateDerivedFunc`（Probe 2 & 3）**：
   - 覆盖 6 种半格运算，重点验证 v2.3 §5.5 4 参 `set_union(on.delay_mail.artifact_ref, on.reship_mail.artifact_ref, ...)` 在仅单路 `on.delay_mail` 到来时跳过缺席槽位不报错；`latest_by_revision` 保留 >53-bit 精确整数、拒绝负 `rev`；
   - 将 `BuildGateDerivedFunc` 接入 `016` `gatedomain.ApplyObservations`，验证裸变量 `<merge_slot>` + 非布尔中间引脚 `latest_incident_at = max_time(delay_at, reship_at)` + `contains(labels, "非关键路径")` 空安全求值；验证 `onErr` 回调触发且出错时 `Pins` 与 `GCWhen` 双降级为 `TriUnknown`；验证 `gate.Derived` 环在 `NewExprEvaluator` 构造期 fail-closed 报错。
3. **双形态 `gate.*` 寻址、AST 边沿函数、`ingested_at` 剥离与 `require.unchanged`（Probe 1, 2 & 4）**：
   - 验证同一 `EvalContext` 下未索引 `gate.pr_auto_merge.ready` 与数值索引 `gate.issue_tracker[123].open` 均精确求值；
   - 验证 AST 级 `rising(gate.pr_auto_merge.ready)` 在稳态 `ready == true`（`Rising["ready"] == false`）时返回 `TriFalse`，仅在边沿 `Rising["ready"] == true` 时返回 `TriTrue`；
   - 验证即使 `SelfEvent` 传入 `"ingested_at"` 也被静默剥离不可读取（且调用方原 map 未被修改）；验证 `EvalReflexRequire` 产出稳定 `"sha256:..."` 摘要与 `reflex.Require == nil` 默认放行；验证 `EvalRetireWhen` 越界报错与循环 `locals` 构造期报错。
4. **序列化真实边界与全局门禁收口（Probe 5）**：
   - 经 `015` `lang.CompileDir` → `WritePlan` → `LoadPlan` 真实 `.nervplan` 产物构造 `NewExprEvaluator`，执行端到端求值断言；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `funlen <= 80`、`gocognit <= 30`、`depguard`（零 `nib`）与全部单测 `< 30s` 全绿通过。
