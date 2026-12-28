# 分片 012：`internal/lang` 三大内核原语块（`gate` / `timeout` / `neuron`）解码与时长解析

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2–§2.3 & §5.1–§5.5，以及 [010-lang-loader-and-golden-registry.md](./010-lang-loader-and-golden-registry.md)。
> **前置依赖**：分片 `010`（`loader.go`、`golden.AsHclBlocks`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `internal/lang/` 中实现 `4 + 3` 双层原语架构中的**三大内核状态与时间原语块**（单标签 `<block> "<name>"`）解码，零外部插件依赖；`gate`/`timeout`/`neuron` 直接从 `[]*golden.HclBlock` 解码（**不注册进 `golden.RegisterBlock`**，从而保证 `golden.AsHclBlocks` 不会前置 `""` 标签，`len(b.Labels) == 1` 恒成立）：

1. **支持天数 `d` 的确定性时长解析器 `ParseDuration`**：Go 标准库 `time.ParseDuration` 不支持 v2.3 §5 中的 `"7d"`/`"14d"`/`"30d"`；提供纯整数/定点数分段解析的 `ParseDuration(raw string) (time.Duration, error)`，支持单位 `ns`/`us`/`µs`/`μs`/`ms`/`s`/`m`/`h`/`d`（`1d = 24 * time.Hour`），`"0s"`/`"0d"` 返回 `(0, nil)`（由调用方按字段要求校验 `> 0`），严格拒绝负数、符号前缀/内嵌符号、内部空白、裸 `"0"`、非法单位与单段/累加 `int64` 溢出。
2. **`gate "<name>"` 四段式物化视图块**：解码 `key_by`（`string` 或 `number`）、`on "<slot>"`（1..N）、`merge`（恰好 1 个）、`derived`（恰好 1 个）与 `gc { when, idle_for }`（0 或 1 个），校验槽位名与派生引脚名无冲突。
3. **`timeout "<name>"` 块**：解码 `while`（必填）、`after`（必填正时长 `> 0`）、`repeat_every`（可选正时长 `> 0`）。
4. **`neuron "<name>"` 块**：解码 `key_by`（`string` 或 `number`）、`threshold`（必填有限正 `cty.Number`）、`decay`（必填正时长 `> 0`）、`cooldown = { mute_for = "<duration>" }`（可选对象，`mute_for` 必填正时长）、`input "<name>"`（1..N）与 `emit "<name>"`（1..N）。

- **绝对禁止事项**：
  - **严禁**过滤掉或禁止 `golden.MetaAttributeNames`（`for_each`/`depends_on`）与 `golden.MetaNestedBlockNames`（`precondition`/`dynamic`）；
  - **严禁**将 `gate`/`timeout`/`neuron` 注册进 `golden.RegisterBlock`；
  - **严禁**在本分片实现 `[NERV002]`/`[NERV004]`/`[NERV007]` 语义校验（留给 `013`/`014`）；
  - **严禁**修改 `010`/`011` 已有源码。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/block_kernel.go` | `lang` | `KeyType`、`ParseDuration`、`GateBlock`、`TimeoutBlock`、`NeuronBlock`、`KernelBlocks` 与 `DecodeKernelBlocks`（拆小函数满足 `funlen <= 80`） |
| Create | `internal/lang/block_kernel_test.go` | `lang_test` | 三大块正例解码（覆盖 v2.3 §5.1–§5.5 全部样例）、`ParseDuration` 溢出/分段边界、非法嵌套/缺必填/名冲突反例与 5 探针对抗矩阵 |

---

## 3. 保姆级实现细则

### 3.1 `ParseDuration` 与 `KeyType`

- `type KeyType string`：`KeyTypeString KeyType = "string"`、`KeyTypeNumber KeyType = "number"`；
- `parseKeyBy(expr hcl.Expression) (KeyType, hcl.Diagnostics)`：通过 `hcl.AbsTraversalForExpr(expr)` 解析**恰好 1 段** `hcl.TraverseRoot`，仅接受 `"string"` 或 `"number"`（拒绝引号字符串 `"string"`、多段路径 `string.foo` 与其他类型如 `bool`）。
- `func ParseDuration(raw string) (time.Duration, error)`：
  - 先 `s := strings.TrimSpace(raw)`；若 `s == ""`、含 `-`、含 `+`（含前导 `+5s` 与内嵌 `1d+2h`）、或含内部空白（如 `"1d 2h"`）直接报错；
  - 逐段扫描 `<integer>[.<fraction>]<unit>`（要求至少 1 段且每段必须带显式单位，拒绝裸 `"0"`），支持单位 `ns`、`us`、`µs`、`μs`、`ms`、`s`、`m`、`h`、`d`（`1d = 24 * time.Hour`），支持如 `"1.5d"`、`"1d12h"`、`"1d2d"`（同单位累加）；
  - **零丢精度且防回绕整数算术**：整数部分与小数部分均用 `int64`/`uint64` 定点缩放（严禁直接 `int64(float64(...))` 导致 `math.MaxInt64` 舍入回绕成负数！），对**每段换算**与**总和累加**（`part > math.MaxInt64 - total`）均执行严格溢出检查（拦截 `"106752d"` 与 `"106751d24h"`）；
  - `"0s"`/`"0d"` 返回 `(0, nil)`；本分片内所有时长配置字段（`gc.idle_for`、`timeout.after`、`timeout.repeat_every`、`neuron.decay`、`neuron.cooldown.mute_for`）均强制要求 `d > 0`。

### 3.2 `DecodeKernelBlocks` 冻结签名与结构体

```go
func DecodeKernelBlocks(blocks []*golden.HclBlock) (KernelBlocks, hcl.Diagnostics)
```

- 结构体定义：`GateOnSlot{Name, FromExpr, KeyExpr, WhenExpr, Range}`、`GateGCSpec{WhenExpr, IdleFor, Range}`、`GateBlock{Name, KeyBy, OnSlots, Merge, Derived, GC, Range}`、`TimeoutBlock{Name, WhileExpr, After, RepeatEvery, Range}`、`NeuronInput{Name, FromExpr, KeyExpr, ScoreExpr, WhenExpr, EvidenceKeyExpr, Range}`、`NeuronEmit{Name, Attrs, Range}`、`NeuronBlock{Name, KeyBy, Threshold, Decay, Cooldown, Inputs, Emits, Range}`、`KernelBlocks{Gates, Timeouts, Neurons}`。
- **确定性诊断顺序铁律**：所有遍历 `hclsyntax.Attributes`、`Merge`、`Derived` 或其他 map 的校验逻辑，**必须先按 key 字典序排序再遍历**，保证诊断输出 100% 确定性。
- 每个块提供 `Address() string`（`gate.<name>`、`timeout.<name>`、`neuron.<name>`）；同类块全局 `Address()` 唯一；每个块校验 `len(b.Labels) == 1` 且名称非空白。
- **`gate "<name>"` 解码细则**：
  - 顶层跳过 `golden.MetaAttributeNames` 后仅允许 `key_by`（必填）；跳过 `golden.MetaNestedBlockNames` 后仅允许 `on`、`merge`、`derived`、`gc` 四类子块；
  - `on "<slot>"`：至少 1 个，`len(labels) == 1`，`<slot>` 非空白且同 `gate` 内不重复；跳过 `golden.MetaAttributeNames`/`golden.MetaNestedBlockNames` 后仅允许 `from`（必填）、`key`（必填）、`when`（可选），拒绝未知属性与非元子块；
  - `merge`：恰好 1 个，`len(labels) == 0`，跳过 `golden.MetaAttributeNames`（防止 `for_each`/`depends_on` 混入槽位表）后至少 1 条属性，拒绝非元子块；
  - `derived`：恰好 1 个，`len(labels) == 0`，跳过 `golden.MetaAttributeNames` 后至少 1 条属性，拒绝非元子块；按排序键检查**若 `derived` 引脚名与 `merge` 槽位名重复，报明确诊断错误**；
  - `gc`：0 或 1 个，`len(labels) == 0`，跳过 `golden.MetaAttributeNames`/`golden.MetaNestedBlockNames` 后仅允许 `when`（必填）与 `idle_for`（必填，静态字符串经 `ParseDuration` 且 `> 0`），拒绝未知属性与非元子块。
- **`timeout "<name>"` 解码细则**：
  - 跳过 `golden.MetaAttributeNames` 后仅允许 `while`（必填）、`after`（必填，`> 0`）、`repeat_every`（可选，`> 0`）；跳过 `golden.MetaNestedBlockNames` 后拒绝所有非元嵌套块。
- **`neuron "<name>"` 解码细则**：
  - 跳过 `golden.MetaAttributeNames` 后仅允许：
    - `key_by`（必填）；
    - `threshold`（必填）：经 `expr.Value(nil)` 必须求值为**已知、非 null 的 `cty.Number`**（严禁字符串隐式转数字，拒绝 `threshold = "1.0"`），且 `f, _ := val.AsBigFloat().Float64()` 满足 `!math.IsNaN(f) && !math.IsInf(f, 0) && f > 0`（拒绝 `0`、`-1` 与 `1e400`）；
    - `decay`（必填，`> 0`）；
    - `cooldown`（可选）：存在时必须为静态对象字面量，**`mute_for` 键必填**（拒绝空对象 `cooldown = {}`、未知键、非字符串值、动态表达式与 `<= 0` 时长）；
  - 跳过 `golden.MetaNestedBlockNames` 后仅允许 `input`（1..N 个，标签唯一非空白；跳过元属性/元子块后仅允许 `from`/`key`/`score` 必填与 `when`/`evidence_key` 可选，禁非元子块）与 `emit`（1..N 个，标签唯一非空白；跳过元属性/元子块后允许 **`0..N`** 条载荷属性存入 `Attrs`，禁非元子块）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/block_kernel_test.go`（含核心单测与 `TestKernelBlocks_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **`ParseDuration` 全边界与溢出矩阵**：
   - 正例：`"30s"`、`"2h"`、`"24h"`、`"7d"`（`168h`）、`"1.5d"`（`36h`）、`"1d12h"`（`36h`）、`"1d2d"`（`72h`）、`"500ms"`、`"0s"`（`0, nil`）、`"0d"`（`0, nil`）；
   - 反例：`""`、`"0"`、`"-5s"`、`"+5s"`、`"1d+2h"`、`"1d-2h"`、`"1d 2h"`、`"106752d"`（单段溢出）、`"106751d24h"`（累加溢出）、`"5w"`（非法单位）。
2. **三大块完整正例（对齐 v2.3 §5.1–§5.5）**：
   - 解码 `gate "issue_tracker"`、`gate "pr_auto_merge"`、`gate "supplier_order"`、`timeout "sofa_delivery_overdue"`、`timeout "missing_waybill"`、`neuron "euv_story_research"` 及空载荷 `emit "ping" {}`。
3. **5 探针对抗与负例矩阵**：
   - `gate` 缺 `merge`/`derived`/无 `on`、双 `merge`/双 `gc`、`merge` 与 `derived` 同名冲突（Probe 2）、`on` 重复槽位、未知属性/子块、诊断顺序跨多次运行 100% 一致；
   - `timeout` 缺 `while`/`after`、`after = "0s"`、`repeat_every = "-1h"`、含未知子块；
   - `neuron` `threshold = 0` / `-1` / `"1.0"` / `1e400`、`cooldown = {}` / `{ unknown = "1h" }`、无 `input`/无 `emit`、重复标签；
   - 重复块地址（双 `gate "dup"`）、`key_by = bool` / `"string"` / `string.foo`；
   - 块内与子块内 `golden` 原生 `for_each`/`depends_on`/`dynamic` 正常放行不误报。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
