# 分片 010：`internal/lang` `.nerv.hcl` 加载器、`golden` 基础配置与 `nerv`/`provider` 头部块

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §2.5 & §5，以及 [AGENTS.md](../../AGENTS.md) §2（绝不重复造 `golden` 轮子）。
> **前置依赖**：Stage 1（`001a`–`009`，特别是 `internal/spi` 的 `ExecutionClass` 与 `IdempotencyClass`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片建立 `internal/lang` 的 `.nerv.hcl` 编译器基础设施与头部块解码，严格基于 `github.com/lonegunmanb/golden` + `hashicorp/hcl/v2` + `zclconf/go-cty`：

1. **目录加载器与 `golden.BaseConfig` 工厂（`loader.go`）**：按字典序确定性加载目录下直接的 `*.nerv.hcl` 常规文件，经 **`golden.AsHclBlocks(syntaxBody.Blocks, writeFile.Body().Blocks())`** 转换为 `[]*golden.HclBlock`（天然兼容 `golden` 原生 `locals`/`variable` 与单标签块归一化），构建 `golden.NewBasicConfigFromArgs`（`DslAbbreviation: "nerv"`、`DslFullName: "nerv"`）并防御性拷贝挂载 `OverrideFunctions`。
2. **`ProviderSchema` 强类型元数据注册表（`schema_registry.go`）**：定义可克隆、线程安全/不可变快照的 `SchemaRegistry`，供外部插件及测试夹具注册双标签块（`signal`/`judge`/`task`/`reflex`）的强类型属性定义（`AttrSchema`）、`spi.IdempotencyClass`、`spi.ExecutionClass` 与 `MaxTimeout`。
3. **`nerv` 头部块与 `provider` 块解码（`block_header.go`）**：
   - `nerv` 与 `provider` 均为**编译期头部块，直接从 `[]*golden.HclBlock` 解码并在进入 `golden.InitConfig` DAG 之前剥离**（不注册进 `golden.RegisterBlock`，避免与 `golden` `expectedLabelCount == 2` 或多别名 `provider` 地址冲突）；
   - `nerv {}`（单模块至多 1 个的显式约束）：解析 `required_providers { <name> = { source = "...", version = "..." } }` 映射属性语法与 0..N 个 `retire "<reason>" { on = <expr>; when = <expr> }` 声明式退役出口；
   - `provider "<name>" {}`：解析 `alias`/`model`/`transport` 并保留其余属性原始 `hcl.Expression` 供 `014` `[NERV006]` 检查。

- **绝对禁止事项**：
  - **严禁**重复实现 `golden` 已提供的 `variable`/`locals`/`for_each`/`depends_on`/`precondition`/`dynamic` 解析逻辑；过滤元属性/元子块必须调用 `golden.MetaAttributeNames` / `golden.MetaNestedBlockNames`；
  - **严禁**直接调用 `golden.NewHclBlock` 绕过 `golden.AsHclBlocks`；
  - **严禁**在本分片实现 `signal`/`judge`/`task`/`reflex`（留给 `011`）或 `gate`/`timeout`/`neuron`（留给 `012`）；
  - **严禁**引入 `nib` 依赖或 CGo。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/loader.go` | `lang` | `SourceFile`、`LoadedConfig`、`ErrNoConfigFiles`、`LoadDirectory`、`LoadSourceBytes`、`NewBaseConfig` |
| Create | `internal/lang/schema_registry.go` | `lang` | `BlockKind`、`AttrSchema`、`BlockSchema`、`SchemaRegistry`（`Register`/`Lookup`/`Clone`/`ProviderFromType`） |
| Create | `internal/lang/block_header.go` | `lang` | `NervBlock`（`RequiredProvider`、`RetireRule`）、`ProviderBlock` 与 `DecodeNervBlocks`/`DecodeProviderBlocks` |
| Create | `internal/lang/loader_test.go` | `lang_test` | 目录加载确定性、语法错诊断、`SchemaRegistry` 冲突与克隆、`nerv`/`retire`/`provider` 解码与 5 探针对抗矩阵 |
| Modify | `go.mod` | — | 直接引入 `github.com/lonegunmanb/golden`、`github.com/hashicorp/hcl/v2`、`github.com/zclconf/go-cty` |
| Modify | `go.sum` | — | 由 `go mod tidy` 更新校验和 |

---

## 3. 保姆级实现细则

### 3.1 `internal/lang/loader.go`

- `const ConfigSuffix = ".nerv.hcl"`、`var ErrNoConfigFiles = errors.New("lang: no .nerv.hcl files found")`；
- `type SourceFile struct { Path string; Source []byte }`、`type LoadedConfig struct { BaseDir string; Files []SourceFile; Blocks []*golden.HclBlock }`；
- `LoadDirectory(ctx context.Context, dir string) (LoadedConfig, hcl.Diagnostics, error)`：
  1. 检查 `ctx.Err()`，将 `dir` 转为 `filepath.Clean(absDir)` 并确认是存在目录；
  2. 读取目录直接子项（不递归），按文件名严格升序筛选后缀 `.nerv.hcl` 且经 `os.Stat` 确认为常规文件（跳过子目录及指向目录的符号链接）；无匹配文件返回 `ErrNoConfigFiles`；
  3. 对每个文件先调用 `hclsyntax.ParseConfig(src, path, hcl.InitialPos)`：
     - **若 `syntaxDiags.HasErrors()`**：仅追加 `syntaxDiags` 并 `continue` 跳过下一文件（绝不调用 `hclwrite`/`AsHclBlocks`，防止畸形 HCL 引发块数不一致 panic 或重复诊断）；
     - 校验 `len(syntaxBody.Attributes) > 0`：对每个顶层游离属性（如文件根部裸写 `foo = "bar"`）发出 `hcl.Diagnostic` 错误；
     - 随后调用 `hclwrite.ParseConfig`（检查诊断）并通过 **`golden.AsHclBlocks(syntaxBody.Blocks, writeFile.Body().Blocks())`** 转换为 `[]*golden.HclBlock` 追加到 `loaded.Blocks`。
- `LoadSourceBytes(filename string, src []byte) (LoadedConfig, hcl.Diagnostics, error)`：纯内存加载入口；若 `strings.TrimSpace(filename) == ""` 归一化为 `"<memory>.nerv.hcl"`，复用同一单文件解析逻辑。
- `NewBaseConfig(ctx context.Context, baseDir string, overrideFuncs map[string]function.Function) *golden.BaseConfig`：调用 `golden.NewBasicConfigFromArgs(golden.NewBaseConfigArgs{Basedir: baseDir, Ctx: ctx, DslAbbreviation: "nerv", DslFullName: "nerv"})`，并以 **`maps.Clone(overrideFuncs)`** 防御拷贝赋值给 `cfg.OverrideFunctions`（遵守 `golang-safety`）。

### 3.2 `internal/lang/schema_registry.go`

- `type BlockKind string`：`KindSignal = "signal"`、`KindJudge = "judge"`、`KindTask = "task"`、`KindReflex = "reflex"`；
- `type AnswerKind string`：`AnswerNone = ""`、`AnswerProb = "PROB"`、`AnswerClass = "CLASS"`、`AnswerScore = "SCORE"`（供 `013a`/`013b` 静态识别 `judge` 概率胶囊族）；
- `type AttrSchema struct { Name string; Type cty.Type; Required bool; SecretRef bool }`；
- `type BlockSchema struct { Kind BlockKind; Provider string; TypeName string; Execution spi.ExecutionClass; Idempotency spi.IdempotencyClass; MaxTimeout time.Duration; Attributes map[string]AttrSchema; Outputs map[string]cty.Type; OutputAnswers map[string]AnswerKind; DynamicAnswerAttr string; DynamicAnswerKind AnswerKind }`：
  - `Validate() error`：
    1. `Kind` 为合法枚举、`Provider`/`TypeName` 经 `strings.TrimSpace` 非空；
    2. 调用 `ProviderFromType(TypeName)` 确认前缀严格等于 `Provider` 且下划线后 `<type>` 非空（拒绝 `"github_"` 尾空后缀！）；
    3. `Execution` 合法；`MaxTimeout >= 0`；
    4. 当 `Kind == KindReflex` 时 `Idempotency` 必须为合法枚举；
    5. 当 `Kind == KindTask` 时强制 `Execution == spi.ExecutionComplexOffload` 且 `MaxTimeout <= 120 * time.Second`（落实宪法原则 I/III 与 `[NERV005]`）；
    6. `Attributes` 每项键非空白、等于 `attr.Name` 且 `attr.Type != cty.NilType`；`Outputs` 每项键非空白且 `typ != cty.NilType`；
    7. `OutputAnswers` / `DynamicAnswerAttr` / `DynamicAnswerKind` 仅允许用于 `Kind == KindJudge`（`OutputAnswers` 键须非空白且值合法；若 `DynamicAnswerAttr != ""`，该属性名必须存在于 `Attributes` 且 `DynamicAnswerKind != AnswerNone`）。
- `SchemaRegistry`（内部以 `sync.RWMutex` 保护读写安全）：
  - `NewSchemaRegistry() *SchemaRegistry`；
  - `Register(schema BlockSchema) error`：先 `schema.Validate()`，深拷贝 `Attributes`/`Outputs`，按 `(Kind, TypeName)` 注册，重复返回 `ErrDuplicateSchema`；
  - `Lookup(kind BlockKind, typeName string) (BlockSchema, bool)`：返回深拷贝副本；
  - `Clone() *SchemaRegistry`：返回完整深拷贝的新注册表实例（供调用方/单测安全派生扩展而不污染原注册表）；
  - `ProviderFromType(typeName string) (string, error)`：按首个 `_` 切分，要求前缀与后缀经 `strings.TrimSpace` 后均非空（拒绝 `"github"`、`"github_"`、`"_event"`）。

### 3.3 `internal/lang/block_header.go`

- **`NervBlock`**（`nerv { ... }`，故意限定每模块至多 1 个 `nerv` 块以保持配置清晰）：
  - `RequiredProvider struct { Name string; Source string; Version string; Range hcl.Range }`；
  - `RetireRule struct { Reason string; OnExpr hcl.Expression; WhenExpr hcl.Expression; Range hcl.Range }`；
  - `DecodeNervBlocks(blocks []*golden.HclBlock) (*NervBlock, hcl.Diagnostics)`：
    1. 筛选 `b.Type == "nerv"`：0 个返回 `(nil, nil)`；`> 1` 个对多余块报 `hcl.Diagnostic` 错误；校验 `len(b.Labels) == 0`；
    2. 不允许顶层裸属性（过滤 `golden.MetaAttributeNames` 后仍有属性即报错）；仅允许嵌套块 `required_providers`（至多 1 个，`len(labels) == 0`，内部无嵌套子块）与 `retire`（0..N 个，`len(labels) == 1` 且 `Reason` 非空白、不可重复）；未知嵌套块（过滤 `golden.MetaNestedBlockNames`）报错；
    3. `required_providers` 块内每条属性按 v2.3 §5 映射语法 `<name> = { source = "...", version = "..." }` 解析：必须是对象字面量，仅允许 `source` 与 `version` 两个非空白字符串键（未知键、非对象、非字符串、缺键均报带 `Range` 的诊断）；
    4. 每个 `retire "<reason>"` 块内仅允许 `on`（必填 `hcl.Expression`）与 `when`（可选 `hcl.Expression`），未知属性（过滤 `golden.MetaAttributeNames`）或未知嵌套块（过滤 `golden.MetaNestedBlockNames`）均报诊断。
- **`ProviderBlock`**（`provider "<name>" { ... }`）：
  - `ProviderBlock struct { Name string; Alias string; Model string; Transport string; Attributes map[string]hcl.Expression; Range hcl.Range }`；
  - `Address() string`：无 `Alias` 返回 `"provider." + Name`，有 `Alias` 返回 `"provider." + Name + "." + Alias`；
  - `DecodeProviderBlocks(blocks []*golden.HclBlock) ([]ProviderBlock, hcl.Diagnostics)`：
    1. 筛选 `b.Type == "provider"`：校验 `len(b.Labels) == 1` 且 `Name` 非空白；不允许未知嵌套块（过滤 `golden.MetaNestedBlockNames`）；
    2. 若出现 `alias`/`model`/`transport` 属性，解析静态字符串字面量且**拒绝空/纯空白字符串**（如 `alias = ""` 报错，防静默折叠为默认地址）；
    3. 过滤 `golden.MetaAttributeNames` 后保留其余全部属性原始 `hcl.Expression` 到 `Attributes`；检测重复 `Address()` 报诊断错误。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/loader_test.go`（包含核心单测与 `TestLangLoader_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **目录/内存加载与 `AsHclBlocks` 兼容性（Probe 2 & 3）**：
   - 多 `.nerv.hcl` 文件混合非 `.nerv.hcl` 文件与子目录：严格按文件名升序加载；空目录返回 `ErrNoConfigFiles`；取消 `ctx` 返回 `context.Canceled`；
   - `locals { a = 1; b = 2 }` 与 `variable "x" {}` 经 `AsHclBlocks` 正确归一化；
   - 顶层游离属性（`foo = "bar"`）报诊断错误；畸形语法文件报诊断且不引发 `AsHclBlocks` panic；`LoadSourceBytes("", src)` 归一化默认文件名。
2. **`SchemaRegistry` 契约、克隆与不可变性（Probe 2 & 4）**：
   - 重复注册返回 `ErrDuplicateSchema`；`ProviderFromType("github_")` / `ProviderFromType("_foo")` / `ProviderFromType("github")` 均拒绝；
   - `KindTask` 误配 `ExecutionPureNetworkIO` 或 `MaxTimeout = 121s` 均被拒绝；非法 `Attributes`/`Outputs` 拒绝；
   - `Clone()` 派生新注册表后向新表注册不影响原表；外部修改原 `Attributes` map 不影响已注册副本；`NewBaseConfig` 外部修改 `overrideFuncs` map 不影响 `cfg.OverrideFunctions`。
3. **`nerv` 头部块与 `provider` 块全边界解码（Probe 1 & 2）**：
   - 完整解析 v2.3 §5 公共头部（`required_providers` 映射语法）与 §5.6 场景六（双 `retire` 规则）；
   - 反例覆盖：重复 `nerv` 块、带标签 `nerv "x"`、`required_providers` 未知键/非对象/缺 `version`、重复 `retire` `reason`、`retire` 缺 `on` 或含未知属性/子块、`provider` 空 `alias = ""`、重复 `provider` 地址、未知子块；
   - 多账号别名 `provider "github" { alias = "secondary" }` 与默认 `provider "github"` 共存通过。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认零 `nib`、零 CGo、`tmgocheck`/`deadcode -test` 全绿且 `< 30s`。
