# 分片 015：`internal/lang` 确定性 `CompiledPlan` IR、`PlanRevision` SHA-256 与 `.nervplan` 归档

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.4–§2.5 & §6.2，以及 [014-lang-static-gates-and-diagnostics.md](./014-lang-static-gates-and-diagnostics.md)。
> **前置依赖**：分片 `014`（`ValidateModule` 与全部 `[NERV001]`–`[NERV007]` 门禁）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将通过全部静态门禁（`[NERV001]`–`[NERV007]`）的 `ValidatedModule` 编译为**可持久化、跨平台 100% 字节级确定性、自带防篡改校验的 `.nervplan` 计划产物**（供 Stage 3 `nerv plan` / `nerv replay` 直接消费）：

1. **`CompiledPlan` 冻结 IR 与块间依赖 DAG 环检测（`plan.go`）**：
   - 冻结 `CompiledPlan` 及全部 7 个子 DTO 结构体（零宿主绝对路径、零时间戳、零明文密钥、嵌套切片/map 零 `omitempty` 遵守 `tmgocheck` `dtoomitempty`）；
   - 提取全量块间依赖边（含 `locals` 传递展开），对 `Kind == "state"` 纯同步电平子图执行 DFS 环检测——拒绝非法同步电平循环（如 `gate.a` ↔ `gate.b` 经 `derived`/`gc.when`/`locals` 互引用），同时放行经异步 `Kind == "event"` 回执的合法闭环（如 `reflex.sofa_new_run.succeeded -> gate.sofa_run_sla`）。
2. **`PlanRevision` SHA-256 与 `.nervplan` 原子归档（`plan_archive.go`）**：
   - 纯函数 `ComputePlanRevision(plan)`（不篡改输入、不把 `nil` 静默归一化为 `[]`，杜绝删除字段绕过篡改校验）；
   - `WritePlan(path, plan)`（先校验再建目录、同目录临时文件 `Sync()`/`Close()` + Windows 安全重命名、出错清理临时文件）与 `LoadPlan(path)`（`DisallowUnknownFields` + 尾随垃圾检测 + `FormatVersion` 校验 + 重算 SHA-256 比对 `PlanRevision`）。

- **绝对禁止事项**：
  - **严禁**在 `CompiledPlan` 中序列化宿主机绝对路径或 `time.Now()`；
  - **严禁**对未通过 `ValidateModule` 或含同步环的配置产出非空 `*CompiledPlan`；
  - **严禁**在任何 DTO 的切片或 map 字段上加 `omitempty`。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/plan.go` | `lang` | `PlanFormatVersion`、冻结 `CompiledPlan` 与全部 7 个子 DTOs、`CompileDir`/`CompileModule`、安全源码切片与同步环 DFS 检测 |
| Create | `internal/lang/plan_archive.go` | `lang` | `ErrPlanCorrupted`、`ComputePlanRevision`、`WritePlan`（Windows 安全原子写 + 失败清理）与 `LoadPlan`（防篡改/防尾随垃圾） |
| Create | `internal/lang/plan_test.go` | `lang_test` | 跨目录/CRLF 确定性、同步环拒绝（直连+经 `locals`）、`.nervplan` 往返/篡改/省略字段/临时文件清理与 5 探针对抗矩阵 `TestPlan_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `CompiledPlan` 与 7 个子 DTO 冻结结构（`plan.go`，切片/map 零 `omitempty`）

```go
const PlanFormatVersion = 1

var ErrPlanCorrupted = errors.New("lang: compiled plan corrupted or tampered")

type PlanRequiredProvider struct {
	Name    string `json:"name"`
	Source  string `json:"source"`
	Version string `json:"version"`
}

type PlanProvider struct {
	Address    string            `json:"address"`
	Name       string            `json:"name"`
	Alias      string            `json:"alias,omitempty"`
	Model      string            `json:"model,omitempty"`
	Transport  string            `json:"transport,omitempty"`
	Attributes map[string]string `json:"attributes"`
}

type PlanRetireRule struct {
	Reason   string `json:"reason"`
	OnExpr   string `json:"on_expr"`
	WhenExpr string `json:"when_expr,omitempty"`
}

type PlanRequireSpec struct {
	Condition string   `json:"condition,omitempty"`
	Unchanged []string `json:"unchanged"`
}

type PlanExternalNode struct {
	Address     string               `json:"address"`
	Kind        BlockKind            `json:"kind"`
	TypeName    string               `json:"type_name"`
	Name        string               `json:"name"`
	Provider    string               `json:"provider"`
	Execution   spi.ExecutionClass   `json:"execution"`
	Idempotency spi.IdempotencyClass `json:"idempotency,omitempty"`
	OnExpr      string               `json:"on_expr,omitempty"`
	WhenExpr    string               `json:"when_expr,omitempty"`
	Model       string               `json:"model,omitempty"`
	TimeoutNS   int64                `json:"timeout_ns,omitempty"`
	Require     *PlanRequireSpec     `json:"require,omitempty"`
	Attrs       map[string]string    `json:"attrs"`
}

type PlanGateOnSlot struct {
	Name     string `json:"name"`
	FromExpr string `json:"from_expr"`
	KeyExpr  string `json:"key_expr"`
	WhenExpr string `json:"when_expr,omitempty"`
}

type PlanGateGC struct {
	WhenExpr  string `json:"when_expr"`
	IdleForNS int64  `json:"idle_for_ns"`
}

type PlanGateNode struct {
	Address string            `json:"address"`
	Name    string            `json:"name"`
	KeyBy   KeyType           `json:"key_by"`
	OnSlots []PlanGateOnSlot  `json:"on_slots"`
	Merge   map[string]string `json:"merge"`
	Derived map[string]string `json:"derived"`
	GC      *PlanGateGC       `json:"gc,omitempty"`
}

type PlanTimeoutNode struct {
	Address       string `json:"address"`
	Name          string `json:"name"`
	WhileExpr     string `json:"while_expr"`
	AfterNS       int64  `json:"after_ns"`
	RepeatEveryNS int64  `json:"repeat_every_ns,omitempty"`
}

type PlanNeuronInput struct {
	Name            string `json:"name"`
	FromExpr        string `json:"from_expr"`
	KeyExpr         string `json:"key_expr"`
	ScoreExpr       string `json:"score_expr"`
	WhenExpr        string `json:"when_expr,omitempty"`
	EvidenceKeyExpr string `json:"evidence_key_expr,omitempty"`
}

type PlanNeuronEmit struct {
	Name  string            `json:"name"`
	Attrs map[string]string `json:"attrs"`
}

type PlanNeuronNode struct {
	Address           string            `json:"address"`
	Name              string            `json:"name"`
	KeyBy             KeyType           `json:"key_by"`
	Threshold         float64           `json:"threshold"`
	DecayNS           int64             `json:"decay_ns"`
	CooldownMuteForNS int64             `json:"cooldown_mute_for_ns,omitempty"`
	Inputs            []PlanNeuronInput `json:"inputs"`
	Emits             []PlanNeuronEmit  `json:"emits"`
}

type PlanEdge struct {
	From string `json:"from"` // 上游块地址，如 "signal.github_pr_state.pr" 或 "gate.pr_auto_merge"
	To   string `json:"to"`   // 下游块地址（Kind=="retire" 时固定为 "retire." + rule.Reason）
	Kind string `json:"kind"` // "event" | "state" | "retire"
}

type CompiledPlan struct {
	FormatVersion     int                    `json:"format_version"`
	PlanRevision      string                 `json:"plan_revision"`
	NibRequired       bool                   `json:"nib_required"`
	RequiredProviders []PlanRequiredProvider `json:"required_providers"`
	Providers         []PlanProvider         `json:"providers"`
	RetireRules       []PlanRetireRule       `json:"retire_rules"`
	Signals           []PlanExternalNode     `json:"signals"`
	Judges            []PlanExternalNode     `json:"judges"`
	Tasks             []PlanExternalNode     `json:"tasks"`
	Reflexes          []PlanExternalNode     `json:"reflexes"`
	Gates             []PlanGateNode         `json:"gates"`
	Timeouts          []PlanTimeoutNode      `json:"timeouts"`
	Neurons           []PlanNeuronNode       `json:"neurons"`
	Locals            map[string]string      `json:"locals"`
	Edges             []PlanEdge             `json:"edges"`
}
```

- **安全源码切片**：`sliceExprSource(filesByPath map[string][]byte, expr hcl.Expression) (string, error)`——`expr == nil` 返回 `("", nil)`；严格校验 `r.Filename` 存在于 `filesByPath` 且 `0 <= r.Start.Byte <= r.End.Byte <= len(src)`（越界返回明确错误，零 panic）；对切片结果执行 `\r\n` → `\n` 与 `strings.TrimSpace` 归一化。
- **嵌套非空归一化与确定性排序**：`CompileModule` 构造 `CompiledPlan` 时，顶层与全部嵌套切片/map（`PlanProvider.Attributes`、`PlanExternalNode.Attrs`、`PlanRequireSpec.Unchanged`、`PlanGateNode.OnSlots/Merge/Derived`、`PlanNeuronNode.Inputs/Emits/Emits[i].Attrs`）均归一化为非 `nil` 空集合，且所有切片按主键字典序排序去重。
- **全量边提取与 `Kind == "state"` 同步环 DFS 检测**：
  - 边提取覆盖：`on`/`from`（`Kind: "event"`）、`gate.derived` / `gate.gc.when` / `gate.on.<slot>.when` / `timeout.while` / `reflex.require` / `judge`/`task`/`reflex` `when` 与属性中引用的其他块（`Kind: "state"`，排除同 `gate` 自引用，并**对 `local.<name>` 执行传递展开**）、以及 `nerv.retire`（`Kind: "retire"`，`To: "retire." + rule.Reason`）；
  - 对 `Kind == "state"` 子图执行确定性 DFS 环检测：一旦发现同步环（例如 `gate.a` ↔ `gate.b` 经 `derived`/`gc.when` 或经 `locals` 间接互引用），`CompileModule` 立即返回 `(nil, diags, nil)` 报明确诊断错误。

### 3.2 `plan_archive.go` 规范哈希与原子归档

- `ComputePlanRevision(plan *CompiledPlan) (string, error)`：
  - 若 `plan == nil` 返回错误；
  - 纯函数零原地修改：浅拷贝外层结构并置 `cp.PlanRevision = ""`（**绝不静默把 `nil` 切片/map 改为 `[]`/`{}`**，否则篡改删除 `.nervplan` 中的某个切片字段后会绕过校验！），使用统一无 HTML 转义编码器（`enc.SetEscapeHTML(false)`）编码规范 JSON 并计算 `"sha256:" + hex`。
- `WritePlan(path string, plan *CompiledPlan) error`：
  - **在 `os.MkdirAll` 之前**校验 `plan != nil`、`plan.FormatVersion == PlanFormatVersion`、重算 `ComputePlanRevision(plan)` 确认与 `plan.PlanRevision` 严格一致（不匹配返回 `ErrPlanCorrupted`，不建目录不写盘）；
  - `os.MkdirAll(filepath.Dir(path), 0o755)` 后，在同目录 `os.CreateTemp(filepath.Dir(path), ".nervplan-*.tmp")` 写入缩进规范 JSON（`SetEscapeHTML(false)` + 尾部 `\n`）→ `Sync()` → `Close()` → Windows 安全重命名（出错路径 `defer os.Remove(tmpPath)` 绝不残留临时文件）。
- `LoadPlan(path string) (*CompiledPlan, error)`：
  - 读取文件后使用 `json.NewDecoder` + `dec.DisallowUnknownFields()` 解码，再执行第二次 `dec.Decode(&struct{}{})` 确认仅返回 `io.EOF`（拦截尾随拼接垃圾）；
  - 校验 `plan.FormatVersion == PlanFormatVersion`（不匹配返回 `fmt.Errorf("%w: unsupported format_version %d", ErrPlanCorrupted, plan.FormatVersion)`）；
  - 重算 `ComputePlanRevision(plan)` 严格比对 `plan.PlanRevision`（不匹配返回 `ErrPlanCorrupted`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/plan_test.go`（含核心单测与 `TestPlan_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **跨目录与 CRLF/LF 100% 字节级确定性（Probe 2 & 3）**：
   - 同一套 v2.3 §5.3 规则分别写入两个不同名称的 `t.TempDir()`（一份 `\r\n`、一份 `\n`），调用 `CompileDir` 与 `WritePlan`，断言两份产物的 `PlanRevision` 与落盘字节 **100% 完全一致**。
2. **异步反馈合法与同步环拒绝（Probe 1 & 2）**：
   - 验证 v2.3 §5.2 `reflex.sofa_new_run.dispatch_to_sofa.succeeded -> gate.sofa_run_sla` 异步回执边合法通过；
   - **直接同步环**：`gate.a.derived` 引用 `gate.b[self.key].x` 且 `gate.b.derived` 引用 `gate.a[self.key].y` → `CompileModule` 返回 `plan == nil` 且 `diags.HasErrors() == true`；
   - **经 `locals` 间接同步环**：`gate.a.gc.when` 经 `local.from_b` 引用 `gate.b` 且 `gate.b.gc.when` 经 `local.from_a` 引用 `gate.a` → 同样返回 `plan == nil` + 诊断错误；
   - 未通过 `ValidateModule`（如 `[NERV006]` 明文密钥）→ 返回 `plan == nil`。
3. **`.nervplan` 持久化、篡改/省略字段拦截与临时文件清理（Probe 3 & 4）**：
   - `WritePlan` → `LoadPlan` 完整往返字段 100% 相等；`ComputePlanRevision(nil)` 返回错误；
   - 篡改任意 1 字节、将 `"tasks": []` 删掉或改为 `null`、改错 `format_version`、注入未知字段或尾随 `{}` → `LoadPlan` 全部拒绝（篡改/版本错返回 `errors.Is(err, ErrPlanCorrupted)`）；
   - 向 `WritePlan` 传入脏 `PlanRevision` 或不可写目标目录 → 返回错误且目录中**零 `.nervplan-*.tmp` 残留**。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
