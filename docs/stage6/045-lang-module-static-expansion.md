# 分片 045：`internal/lang` `module` 块编译期静态展开、`output` 与 `providers` 继承

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../stage2/010-lang-loader-and-golden-base.md](../stage2/010-lang-loader-and-golden-base.md)–[015-lang-plan-compiler-and-archive.md](../stage2/015-lang-plan-compiler-and-archive.md) 以及 [041-server-observability-and-triage-rest-api.md](./041-server-observability-and-triage-rest-api.md)。
> **前置依赖**：Stage 2（`010`–`015` `internal/lang` 编译器前端）、Stage 6（`041` `internal/runtime/engine/observe.go`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片为 `nerv` HCL DSL 新增 Terraform 风格的 **`module` 块编译期静态递归展开**（100% 离线确定性、零网络请求、零 TLA+ 变更、零 Speed 0 Actor 改动），支持团队将常用反射弧封装为可复用模块，在编译期完全扁平化为标准 `.nervplan`：

1. **`module` 与 `output` 语法解码及静态递归展开（`internal/lang/module_expand.go`）**：
   - 支持 `module "<name>" { source = "...", for_each = ..., providers = { ... }, <input_vars...> }` 与子模块内 `output "<name>" { value = ... }`、`variable`、`locals` 及全部 `4 + 3` 原语；
   - **来源解析窄接口 `ModuleResolver`**：默认 `LocalModuleResolver{AllowedRoot: loaded.BaseDir}` 支持相对本地路径（`./` 或 `../`，经 `filepath.EvalSymlinks` 校验后目标目录必须严格位于 `AllowedRoot` 内，彻底拦截越界与符号链接逃逸！）；远程 `git::...` 来源经可注入 `ModuleResolver`（由 `046` 注入 `.nerv/modules/` + `modules.lock.json` 离线校验器）解析，未初始化时返回明确诊断错误（提示执行 `nerv init`），**编译器本身永远零网络 I/O**！
   - **深度上限与静态环检测**：支持最多 **4 层** 嵌套（根模块为 0 层，子模块 `1..4` 层；超过 4 层报诊断错），维护规范化模块路径调用栈，发现 `A -> B -> A` 循环引用立即报确定性诊断错；
   - **根模块独占块约束**：子模块内严禁声明 `nerv {}` 与 `provider {}` 顶层块（防别名冲突与 `[NERV001]`/`[NERV006]` 歧义），根模块内严禁声明 `output {}` 块，违例均报明确诊断错。
2. **`provider` 继承、显式 `providers` 映射、原生标识符扁平化与虚拟源码渲染**：
   - 子模块默认继承父模块的默认 `provider`；若 `module` 块声明 `providers = { github = provider.github.work }`，将子模块内对该 `provider` 的引用绑定到指定父 `provider` 实例（未找到目标父 `provider` 报诊断错）；
   - **零改动兼容 `types.go` / `plan.go` / `ReplayHarness`**：展开后的块严格保留 `internal/lang` 原生根前缀与合法 HCL 标识符标签（`signal.<type>.<mangled>`、`reflex.<type>.<mangled>`、`gate.<mangled>`、`timeout.<mangled>`、`neuron.<mangled>`、`local.<mangled>`，其中 `<mangled>` 对完整模块实例路径与 `for_each` key 做确定性无碰撞编码，如区分 `"a-b"`/`"a_b"`/`"org/repo"`），同时通过 `ValidatedModule.ModulePaths map[string]string` 将人类可读逻辑路径（如 `module.pr_guard["repo-a"]`）透传写入 `PlanExternalNode` / `PlanGateNode` / `PlanTimeoutNode` / `PlanNeuronNode` 的 `ModulePath string` 字段；
   - **虚拟扁平源码渲染（兼容 `sliceExprSource`）**：重写完成后，经 `hclwrite` 将展开后的扁平 HCL 渲染为内存虚拟 `SourceFile` 并经 `parseConfigFile` 回填至 `mod.Loaded.Files` / `mod.Loaded.Blocks`（确保 `decodeValidatedModule`、`[NERV001]`–`[NERV007]` 与 `plan.go` `sliceExprSource` 100% 正常工作！），同时将未经重写的原始根模块与子模块源码保留在 `ValidatedModule.ExpandedSourceFiles` 中。
3. **去重多文件源码清单透传（支撑 `nerv-02` 只读 HCL 文件轨）**：
   - 在 `CompiledPlan` 新增 `ExpandedSourceFiles []PlanSourceFile \`json:"expanded_source_files,omitempty"\``（按 `CanonicalKey` 去重——即使 `for_each` 实例化多个副本也只保留一份原始源码，无 `module` 块时保持 `nil` 确保旧 `.nervplan` SHA-256 零漂移！），供 `041` `SnapshotUnit` 与 `044` `nerv-02`「HCL 源码（只读 · N 文件）」展示。

- **绝对禁止事项**：
  - **严禁**在 `internal/lang` 中发起任何网络请求或执行 `os/exec`；
  - **严禁**修改 `contracts/actors/` 或破坏既有无 `module` 块的 `.nerv.hcl` 编址与 `.nervplan` SHA-256 哈希；
  - **严禁**在 `module` 展开后跳过 `[NERV001]`–`[NERV007]`（特别是 `[NERV006]` 子模块明文密钥拦截与 `[NERV005]` 无 `nib` `task` 拦截必须对展开后的全部节点生效！）。

---

## 2. 精确文件清单（共 5 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/lang/module_expand.go` | `lang` | `ModuleResolver` 接口、`ExpandModules`（递归展开 `<=4` 层、环检测、`for_each`、`variable`/`output`/`providers` 映射与地址重写） |
| Modify | `internal/lang/diagnostics.go` | `lang` | `ValidateOptions` 增量添加 `ModuleResolver`/`Context`（保持 `ValidateModule` 签名兼容）、拦截根 `output` 并入口接入 `ExpandModules` |
| Modify | `internal/lang/plan.go` | `lang` | 为 `PlanExternalNode`/`PlanGateNode`/`PlanTimeoutNode`/`PlanNeuronNode` 添加 `ModulePath`，新增 `PlanSourceFile` 与 `CompiledPlan.ExpandedSourceFiles` |
| Modify | `internal/runtime/engine/observe.go` | `engine` | `SnapshotUnit` 优先从 `plan.ExpandedSourceFiles` 构建 `SourceFiles`（同时包含根模块与 `module/<name>/*.nerv.hcl`）并输出节点 `module_path` |
| Create | `internal/lang/module_expand_test.go` | `lang_test` | 嵌套展开、`for_each`、`output` 引用、`providers` 继承/覆写、环检测、深度超限与 5 探针对抗矩阵 `TestModuleExpand_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `ModuleResolver` 接口与本地路径安全边界（`internal/lang/module_expand.go`）

- 窄接口（供 `046` 注入远程 `.nerv/modules/` 离线缓存解析器）：
  ```go
  type ResolvedModule struct {
      CanonicalKey string       // 稳定去重/环检测键（本地为 Clean Abs Path，远程为 lockfile canonical key）
      DisplayRoot  string       // 展示路径前缀，对齐 Terraform 风格如 ".nerv/modules/pr_guard"
      BaseDir      string       // 供子模块继续解析嵌套相对路径的基目录
      Files        []SourceFile // 已按文件名排序的 *.nerv.hcl 源码
  }

  type ModuleResolver interface {
      Resolve(ctx context.Context, fromBaseDir string, rawSource string) (ResolvedModule, error)
  }
  ```
- **默认本地解析器（`LocalModuleResolver{AllowedRoot string}`）**：
  - `AllowedRoot` 默认取根模块 `loaded.BaseDir`（需要跨兄弟目录共享模块的调用方可显式配置更高层 `AllowedRoot`）；
  - 仅接受以 `./` 或 `../` 开头的相对路径（拒绝绝对路径、Windows 盘符、UNC `\\server\share`）；
  - 经 `filepath.EvalSymlinks` 解析后的真实目录**必须严格位于 `AllowedRoot` 内部**（例如 `./modules/a` 引用 `../shared/notify` 落在 `<AllowedRoot>/modules/shared/notify` 合法，而逃逸出 `AllowedRoot` 的 `../` 或符号链接一律拒绝！）且包含至少 1 个常规 `.nerv.hcl` 文件；
  - 若 `rawSource` 为远程前缀（如 `git::` / `https://`）且未配置远程解析器（或缓存缺失），返回明确哨兵错误 `ErrModuleNotInstalled`（转译为诊断提示：`module source %q is not installed; run 'nerv init'`）。

### 3.2 静态递归展开规则（`ExpandModules`）与 `ValidateOptions` 兼容

- `ValidateOptions`（`internal/lang/diagnostics.go`）向后兼容增量字段：`ModuleResolver ModuleResolver`（nil 时回退 `LocalModuleResolver{AllowedRoot: loaded.BaseDir}`）与 `Context context.Context`（nil 时回退 `context.Background()`，`CompileDir(ctx, ...)` 自动注入 `ctx`）；`ValidateModule` 函数签名 100% 不变；
- 顶层 `module` 块校验：
  - 必须恰好有 1 个标签 `module "<name>"`（合法标识符，同作用域内不重名）；
  - 必填字符串属性 `source`；可选元属性 `for_each`（复用 `golden` 求值语义，求值输入属性时绑定 `each.key` 与 `each.value`，按 key 字典序确定性展开；嵌套 `for_each` 组合 `ModulePath` 如 `module.a["k1"].module.b["k2"]`）与 `providers = { <child_alias> = provider.<type>[.<parent_alias>] }`；
  - 其余属性作为输入变量绑定至子模块声明的 `variable "<var>"`（校验所有无 `default` 的必填 `variable` 均已传入，拒绝传入子模块未声明的未知变量！）；
- 递归约束：
  - 根模块深度 `depth = 0`，每进一层子模块 `depth++`，**`depth > 4` 立即报错中止展开**；
  - 维护 `callStack []string`（存 `CanonicalKey`），若当前 `CanonicalKey` 已在 `callStack` 中，立即报 `Circular module dependency` 诊断错；
  - 子模块内禁止 `nerv {}` 与 `provider {}` 块，根模块内禁止 `output {}` 块；
- `provider` 绑定、原生地址扁平化与 `output` 精确替换规则：
  - 子模块内未在 `providers` 显式映射的 `provider.<type>` 自动继承父模块同类型默认 `provider`；显式映射的 `providers = { github = provider.github.work }` 将子模块内 `provider.github` 重写指向父模块 `provider.github.work`；
  - 子模块内所有原语块与 `local` 将标签扁平化为确定性无碰撞合法 HCL 标识符（保留原生根前缀 `signal.<type>.<mangled>`、`reflex.<type>.<mangled>`、`gate.<mangled>`、`timeout.<mangled>`、`neuron.<mangled>`、`local.<mangled>`），记录 `ValidatedModule.ModulePaths[flatAddr] = logicalModulePath`，并重写子模块内部块间引用；
  - **`output "<out>" { value = <expr> }` 精确替换**：先在子模块作用域重写 `output.value`（解析 `var.*`/`local.*`/子块引用）；父模块引用 `module.<name>[["k"]].<out>` 时：
    1. 若带尾随属性访问（如 `module.pr_guard.merge_gate.ready`），要求 `output.value` 为纯遍历引用并直接拼接尾随路径（否则报诊断错）；
    2. 若独立出现：纯遍历直接原样替换不加括号（确保 `rising(gate.<mangled>.ready)` 100% 合法通过 `[NERV002]` 与 `ReplayHarness`！），复合表达式外包圆括号 `(...)` 保持运算优先级；
  - 经 `hclwrite` 渲染虚拟扁平 `SourceFile` 并调用 `parseConfigFile` 回填至 `mod.Loaded.Files`/`mod.Loaded.Blocks`（确保 `plan.go` `sliceExprSource` 切片源码准确无误）；
  - **原始多文件源码去重**：`PlanSourceFile { Path string \`json:"path"\`; Content string \`json:"content"\` }`；`ValidatedModule.ExpandedSourceFiles` 按 `CanonicalKey` 去重（`DisplayRoot` 不含 `for_each` 实例 key，如 `module/pr_guard/main.nerv.hcl`，避免 `for_each` 多实例重复拷贝源码），并遵守单文件 `<= 256 KiB`、单单元总计 `<= 1 MiB`、`<= 64` 文件上限。

### 3.3 向后兼容性保障

- 当根模块不含任何 `module` 块时，`ExpandModules` 为零拷贝快路径：`ModulePath` 保持 `""` 且 `CompiledPlan.ExpandedSourceFiles` 保持 `nil`（`omitempty` 省略，`observe.go` 在 `len(plan.ExpandedSourceFiles) == 0` 时自动回退 `041` 磁盘读取逻辑），**确保 Stage 2–5 所有既有 `.nervplan` SHA-256 与单测 100% 字节级不变！**

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/lang/module_expand_test.go`（含 `TestModuleExpand_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（多级嵌套展开、`for_each` 无碰撞实例隔离、`output` 连线与 `ReplayHarness`）**：
   - 构造 3 层嵌套本地模块（root → `pr_guard`（带 `for_each = toset(["a-b", "a_b"])` 验证无碰撞编码与 `each.key`/`each.value` 绑定）→ `notify_helper`），验证展开后生成原生合法 HCL 标识符地址、对应节点的 `ModulePath` 精确为 `module.pr_guard["a-b"]` / `module.pr_guard["a_b"]`、`output`（含带尾随 `.ready` 的遍历与复合表达式）正确连线到父模块 `reflex`、编译 `.nervplan` 成功且可通过 `ReplayHarness` 端到端运行！
2. **Probe 2（`providers` 隐式继承、显式映射与缺参/多余参数拦截）**：
   - 验证子模块默认继承父 `provider.github`，传入 `providers = { github = provider.github.work }` 时精确绑定到 `provider.github.work`；引用不存在的父 `provider` 报错；缺少必填 `variable` 或传入未声明参数均报精确诊断错。
3. **Probe 3（循环引用、超 4 层嵌套、块作用域禁忌与 `AllowedRoot` 越界拦截）**：
   - `A -> B -> A` 报循环依赖错；5 层嵌套报超深错；子模块内写 `nerv {}` 或 `provider {}`、根模块内写 `output {}` 均报错；`source = "../outside_root"`（逃逸 `AllowedRoot`）、符号链接逃逸、`source = "/etc/passwd"` 或未初始化远程 `git::https://...` 返回明确诊断错误（`ErrModuleNotInstalled`）。
4. **Probe 4（静态门禁穿透子模块：`[NERV006]` 明文密钥 & `[NERV005]` 零 `nib` `task`）**：
   - 在子模块 `.nerv.hcl` 中埋入明文 `token = "ghp_secret123"` → 断言 `[NERV006]` 精准拦截；在子模块内声明 `task` 且 `NibEnabled == false` → 断言 `[NERV005]` 精准拦截；
   - 验证无 `module` 块的既有夹具 `ExpandedSourceFiles == nil` 且 `.nervplan` SHA-256 100% 字节级不变。
5. **Probe 5（`for_each` 源码去重透传至 `observe.go` 与全局质检收口）**：
   - 验证展开后 `CompiledPlan.ExpandedSourceFiles` 按序包含根模块与 `module/<name>/*.nerv.hcl`，且 `for_each` 两个实例复用同一子模块时源码**仅出现 1 份（按 `CanonicalKey` 去重！）**，`engine.SnapshotUnit` 正确输出 `source_files` 与节点 `module_path`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零网络、零 CGo、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
