# 分片 006：`tools/specgen` 前端 —— 冻结 `ActorSpecIR`、`go/packages` 解析器与 `[SPEC001]`–`[SPEC007]` 校验器

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[002-hookspurity-protocol-and-spi.md](./002-hookspurity-protocol-and-spi.md) 与 [003-actorspec-and-actorrt-memharness.md](./003-actorspec-and-actorrt-memharness.md)。
> **前置依赖**：分片 `002`（`internal/protocol`）、`003`（`internal/actorspec`、`internal/actorrt`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片只构建 `tools/specgen` 的**前端编译器管线**（冻结 IR + `go/packages` 类型化 AST 解析与 Stage 自动切分 + 7 条硬性规约静态校验），把 Go 代码生成留给 `007`、TLA+ 代码生成留给 `009`：

1. **冻结中间表示（`tools/specgen/ir.go`）**：定义 `ActorSpecIR`、`TypeRef`、`StageIR`、`StmtIR`、`ExprIR`、`ValidationError` 等全部跨分片冻结结构体（完整覆盖 `003` `actorspec` 全部原语，含 `DomainResp`、`PinID` 与 `MapDel`）。分片 `007`（`gen_go.go`）与 `009`（`gen_tla.go`）直接消费这套结构体。
2. **类型化 AST 解析器与切分点（Cut Point）划分器（`tools/specgen/parser.go`）**：基于 `golang.org/x/tools/go/packages`（显式注入 `GOWORK=off`）解析 `*_spec.go` 中的 `//nerv:*` 与 `//tla:*` 指令，将每个 `//nerv:rpc` 动作方法按顶层切分点自动切分为有序 `[]StageIR`。
3. **静态规约校验器（`tools/specgen/validate.go`）**：对 `ActorSpecIR` 执行 `[SPEC001]`–`[SPEC007]` 7 类可判定静态检查，返回聚合全部诊断的 `*ValidationError`（每条含 `file:line:col: [SPEC00X] msg`）。

- **绝对禁止事项**：
  - **严禁**在本分片生成 `.gen.go` 或 `.tla` 文件；
  - **严禁**创建 `tools/specgen/cmd/specgen`（留给 `007`）或顶层 `cmd/`；
  - **严禁**引入 `golang.org/x/tools` 之外的新第三方依赖。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `tools/specgen/ir.go` | `specgen` | 跨分片冻结的 `TypeRef`、`ActorSpecIR`、`FieldIR`、`ActionIR`、`StageIR`、`StmtIR`、`ExprIR`、`Diagnostic`、`ValidationError` |
| Create | `tools/specgen/parser.go` | `specgen` | `ParseSpecFile(path string) (*ActorSpecIR, error)` 与 `LoadAndValidate(path string) (*ActorSpecIR, error)`（按语句/表达式拆分小函数满足 `funlen <= 80`） |
| Create | `tools/specgen/validate.go` | `specgen` | `ValidateIR(ir *ActorSpecIR) error`（按规则 `[SPEC001]`–`[SPEC007]` 拆分独立校验函数满足 `funlen <= 80`） |
| Create | `tools/specgen/parser_validate_test.go` | `specgen_test` | 正例 Stage 切分断言、`[SPEC001]`–`[SPEC007]` 全反例矩阵与 5 探针对抗测试 `TestSpecParser_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `tools/specgen/ir.go` 冻结结构（`007` 与 `009` 直接消费）

- **跨包类型引用与诊断类型**：
  ```go
  type TypeRef struct {
      PkgPath string // 空串表示内建或同包类型
      PkgName string
      Name    string
  }

  type SourcePos struct {
      File string
      Line int
      Col  int
  }

  type Diagnostic struct {
      Code    string
      Pos     SourcePos
      Message string
  }

  func (d Diagnostic) Error() string // 格式化为 "file:line:col: [SPEC00X] message"

  type ValidationError struct {
      Diagnostics []Diagnostic
  }

  func (e *ValidationError) Error() string   // 逐行拼接所有 Diagnostic.Error()
  func (e *ValidationError) Unwrap() []error // 供 errors.As / errors.Is 检索
  ```
- **核心枚举**：
  - `FieldKind`：`FieldScalar`、`FieldSet`、`FieldSeq`、`FieldMap`；
  - `ActionTrigger`：`TriggerRPC`（默认外部 RPC + WakeSelf）、`TriggerWake`（仅 `sf_wake` 或绑定 reminder）；
  - `CutReason`：`CutEndOfTurn`、`CutEffectsCall`、`CutWakeSelf`、`CutScheduleReminder`、`CutCancelReminder`；
  - `StmtKind`：`StmtRequire`、`StmtBranchRequire`、`StmtAssignCtrl`、`StmtSetAdd`、`StmtSetDel`、`StmtMapSet`、`StmtMapDel`、`StmtLocalVar`、`StmtIf`、`StmtDomainEvalSwitch`、`StmtEmit`、`StmtEffectsCall`、`StmtWakeSelf`、`StmtScheduleReminder`、`StmtCancelReminder`、`StmtReturn`；
  - `ExprKind`：`ExprLitString`、`ExprLitBool`、`ExprLitInt`、`ExprLitNil`、`ExprEnumConst`、`ExprCtrlField`、`ExprReqField`、`ExprLocalVar`、`ExprUnary`、`ExprBinary`、`ExprCall`（受控内置：`SetHas`/`SetLen`/`SetPeek`/`SeqLen`/`SeqHas`/`SeqHead`/`SeqTail`/`SeqAppend`/`SeqPrepend`/`SeqRemove`/`MapGet`/`PinID`/`Implies`/`OutboxEmpty`）、`ExprDomainResp`（对应 `actorspec.DomainResp[TResp]()`）。
- **冻结节点字段**：
  - `FieldIR`：`Name string`、`GoType TypeRef`、`Kind FieldKind`、`ElemType TypeRef`、`KeyType TypeRef`、`Bound int`（正整数，来自 `//tla:bound <N>`，有限类型如 `bool`/枚举可为 `0`）、`DefaultVal string`（默认 Go 零值字面量，可选 `//tla:default <val>` 覆盖）、`Pos SourcePos`；
  - `EnumIR`：`Type TypeRef`、`Values []EnumValueIR`（`Name string`、`Literal string`）；
  - `ActionIR`：`Name string`、`Trigger ActionTrigger`、`ReminderName string`、`SingleFlight bool`、`ReqType TypeRef`（`TriggerWake`/`ReminderName != ""` 允许为空 `TypeRef{}`）、`RespType TypeRef`（允许为空）、`Stages []StageIR`、`Pos SourcePos`；
  - `StageIR`：`Index int`、`Stmts []StmtIR`（本 Stage 内的普通语句，不含切分尾语句）、`CutStmt *StmtIR`（当 `CutReason != CutEndOfTurn` 时指向切分尾语句；`CutEndOfTurn` 时为 `nil`）、`CutReason CutReason`；
  - `SwitchCaseIR`：`EnumValues []string`、`IsDefault bool`、`Body []StmtIR`、`Pos SourcePos`；
  - `EmitKVPair`：`Key string`、`Value ExprIR`；
  - `StmtIR`：`Kind StmtKind`、`Pos SourcePos`、`Cond ExprIR`（`Require`/`BranchRequire`/`If`）、`Field string`（`AssignCtrl`/`SetAdd`/`SetDel`/`MapSet`/`MapDel`）、`Key ExprIR`（`MapSet`/`MapDel`）、`Value ExprIR`（`AssignCtrl`/`SetAdd`/`SetDel`/`MapSet`/`LocalVar`）、`VarName string`（`LocalVar`/`EffectsCall`）、`IsPinned bool`（`LocalVar` 是否由 `actorspec.PinID(...)` 初始化）、`Then []StmtIR`、`Else []StmtIR`、`DomainMethod string`、`EffectsMethod string`、`Args []ExprIR`、`ResultEnumType TypeRef`、`HasResp bool`（`StmtDomainEvalSwitch` 通过 `actorspec.EvalResp` 捕获域响应时为 `true`）、`HasError bool`（`DomainEvalSwitch`/`EffectsCall`）、`Cases []SwitchCaseIR`、`Boundary string`、`TargetActor string`、`TargetID ExprIR`、`TargetMethod string`、`KV []EmitKVPair`、`Reason string`（`WakeSelf`）、`ReminderName string`、`TTL ExprIR`（`ScheduleReminder`）、`Resp ExprIR`、`Err ExprIR`（`Return`）；
  - `ExprIR`：`Kind ExprKind`、`Pos SourcePos`、`StrVal string`、`BoolVal bool`、`IntVal int64`、`EnumType TypeRef`、`EnumValue string`、`Name string`、`Op string`、`Left *ExprIR`、`Right *ExprIR`、`FuncName string`、`Args []ExprIR`、`TypeArg TypeRef`（`ExprDomainResp`）；
  - `ActorSpecIR`：`PackageName string`、`PackagePath string`、`SourceFile string`、`ActorName string`、`ActorType string`、`DomainType TypeRef`、`EffectsType TypeRef`（可选）、`ControlType TypeRef`、`AckReminderName string`、`ControlFields []FieldIR`、`Enums []EnumIR`、`Actions []ActionIR`、`Invariants []PropertyIR`、`Liveness []PropertyIR`。

### 3.2 `tools/specgen/parser.go` 结构体约定与切分规则

- **`packages.Load` 配置**：`Mode: NeedName | NeedFiles | NeedSyntax | NeedTypes | NeedTypesInfo | NeedImports`，`Dir: filepath.Dir(absPath)`，**强制在 `Env` 中追加 `"GOWORK=off"`**（避免环境 `go.work` 干扰）；若包存在编译/类型错误立即返回明确错误。
- **冻结 `//nerv:actor` 结构体约定**（通过 `go/types` 精确识别，零硬编码猜名）：
  1. 结构体注释带 `//nerv:actor <Name>`（可选 `//nerv:actor_type <type>`、`//nerv:ack_reminder <name>`）；
  2. 必须匿名嵌入 `actorspec.Ctx`；
  3. 必须包含恰好 1 个字段其类型实现 `actorspec.Domain`（记录为 `DomainType`，字段名记为解析器识别的 domain 句柄，惯例为 `dom`）；
  4. 可选包含至多 1 个字段其类型实现 `actorspec.Effects`（记录为 `EffectsType`，惯例为 `fx`）；
  5. 必须包含恰好 1 个结构体字段 `ctrl <CtrlStruct>`（与 `003` `PersistedEnvelope[TCtrl, TDom]` 1:1 对齐），`ControlFields` 从 `<CtrlStruct>` 的导出字段提取。
- **支持注释指令**：
  - 字段级（`<CtrlStruct>` 字段上）：`//tla:set`、`//tla:seq`、`//tla:bound <N>`（正整数）、`//tla:default <val>`；
  - 方法级：`//nerv:rpc`、`//nerv:trigger=wake`、`//nerv:reminder=<name>`、`//tla:invariant`、`//tla:liveness`。
- **`StageIR` 自动切分规则**：
  - 仅在动作方法顶层语句流中遇到 `StmtEffectsCall`、`StmtWakeSelf`、`StmtScheduleReminder`、`StmtCancelReminder` 时，将该语句存入当前 Stage 的 `CutStmt`（设置 `CutReason`）并立即开启下一个 `StageIR`；
  - 方法末尾若仍有未封口普通语句（或尚无任何 Stage），以 `CutReason = CutEndOfTurn`、`CutStmt = nil` 封口；
  - 遇到不受支持的 Go 语法（如 `go`、无界 `for`、闭包字面量、非白名单包函数调用）直接记录 `[SPEC001]` 诊断错误（fail-closed）。

### 3.3 `tools/specgen/validate.go` 七条可判定静态校验规则（`[SPEC001]`–`[SPEC007]`）

| 错误码 | 精确可判定静态校验规则 |
| :--- | :--- |
| **`[SPEC001]`** | 受限 AST 语法门禁：禁止不受支持的语句/表达式、禁止非白名单函数调用、禁止未识别的 `actorspec` 形式 |
| **`[SPEC002]`** | 有限状态空间边界：`bool` 与 `Enums` 中定义的有限枚举无需 `//tla:bound`；所有 `FieldSet`、`FieldSeq`、`FieldMap`、整数标量（`int*`/`uint*`）与非枚举 `string` 标量**必须**声明正整数 `//tla:bound <N>`（`N > 0`），保证 TLC 状态空间有界 |
| **`[SPEC003]`** | `switch actorspec.Eval(s.dom.M(...))` 完备性：被 switch 的枚举类型必须穷举全部枚举值（或有显式 `default`），且每个 `case`/`default` 分支体必须非空并至少包含 1 条状态修改、`Emit` 或 `Return` 语句 |
| **`[SPEC004]`** | `SingleFlight` 单栈帧切分安全（纯 AST 可判定）：(1) `s.SingleFlight()` 必须为动作首条语句；(2) `CutEffectsCall` 之前声明的任何非 `IsPinned`（非 `actorspec.PinID` 初始化）局部变量，禁止在 `CutEffectsCall` 之后的任何 Stage 中引用；(3) `SingleFlight` 动作在 `CutEffectsCall` 之后的 Stage 若包含控制态写操作，该 Stage 首条语句必须为 `s.Require(...)` |
| **`[SPEC005]`** | `WakeSelf` 与 `Reminder` 引用完整性：`WakeSelf` 的 `TargetMethod` 必须是本 Actor 已声明动作；`ScheduleReminder`/`CancelReminder` 的 `ReminderName` 须非空且不得等于 `AckReminderName`（空则按 `actorrt.DefaultAckReminderName` 比对） |
| **`[SPEC006]`** | 护卫位置与嵌套切分点禁令：`StmtRequire` 仅允许出现在 Stage 顶部连续护卫段；`StmtBranchRequire` 仅允许出现在 `StmtIf` 或 `StmtDomainEvalSwitch` 分支内；**严禁**将任何切分点语句（`StmtEffectsCall`/`StmtWakeSelf`/`StmtScheduleReminder`/`StmtCancelReminder`）嵌套在 `StmtIf` 或 `StmtDomainEvalSwitch` 内部 |
| **`[SPEC007]`** | 命名与可达性唯一性：必须恰好 1 个 `//nerv:actor` 结构体且至少 1 个 `//nerv:rpc` 动作；动作名、控制字段名、不变量/活性名不得重复；每个 `//nerv:trigger=wake` 动作必须有可达唤醒源（某动作的 `WakeSelf` 指向它，或声明了 `//nerv:reminder=<name>`） |

- `LoadAndValidate(path string) (*ActorSpecIR, error)`：依次调用 `ParseSpecFile` 与 `ValidateIR`，若存在违例返回聚合全部 `Diagnostics` 的 `*ValidationError`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`tools/specgen/parser_validate_test.go`（在 `t.TempDir()` 生成最小自包含 `go.mod` + `*_spec.go` 夹具，使用 `filepath.ToSlash(repoRoot)` 构造跨平台 Windows 安全 `replace github.com/lonegunmanb/nerv => "<slashedRoot>"` 并设置 `GOWORK=off`）包含正例测试与 `TestSpecParser_Adversarial`（顶部 5 行注释映射 Probe 1–5）：

1. **正例解析与 Stage 自动切分**：
   - 构造完整迷你 Actor 规约（覆盖嵌入 `actorspec.Ctx`、`dom`/`fx`/`ctrl`、`FieldScalar`/`FieldSet`/`FieldSeq`/`FieldMap`、`Enum`、`SingleFlight` + `PinID`、`Eval` 穷举 `switch`、`DomainResp[Resp]()`、`SetAdd`/`SetDel`/`MapSet`/`MapDel`、`Emit`、`EffectsCall` 切分、`WakeSelf`、`ScheduleReminder`/`CancelReminder`、`//tla:invariant`、`//tla:liveness`）；
   - 断言 `LoadAndValidate` 通过，精确核对 `TypeRef`（含跨包 `PkgPath`）、`Stages` 数量、`CutStmt`/`CutReason` 顺序与 `ControlFields`。
2. **`[SPEC001]`–`[SPEC007]` 全反例表驱动测试**：
   - 每个错误码至少 1 个精准反例（含非枚举 `string` 缺 `//tla:bound` 触发 `[SPEC002]`、枚举 `switch` 缺值或空分支触发 `[SPEC003]`、`SingleFlight` 跨 `EffectsCall` 引用未 `PinID` 局部变量或缺失重验 `Require` 触发 `[SPEC004]`、`ScheduleReminder` 误用 `AckReminderName` 触发 `[SPEC005]`、`if` 内嵌套 `EffectsCall` 触发 `[SPEC006]`、孤立 `trigger=wake` 触发 `[SPEC007]`）；
   - 多违例并存时断言 `errors.As(err, &valErr)` 返回完整多条 `Diagnostics`，且覆盖 `Diagnostic.Error()`、`ValidationError.Error()` 与 `ValidationError.Unwrap()`（确保 `deadcode -test` 100% 可达）。
3. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`（满足 `funlen <= 80`、`gocognit <= 30`、`deadcode -test`）。
