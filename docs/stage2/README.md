# 阶段二（Stage 2）开发总纲：L1 `golden` HCL 编译器、`[NERV001]`–`[NERV007]` 静态门禁与 Speed 0 纯领域内核

> **面向开发 Agent 的强制阅读说明**：
> Stage 2 包含 **10 个按序递进的微切片（`010`–`012`, `013a`, `013b`, `014`–`018`，每片严格 `SWU <= 12`）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲与对应编号的分片蓝图**，严守以下四条铁律：
> 1. **绝不重复造 `golden` 轮子**：直接复用 `github.com/lonegunmanb/golden` 的块注册、`gohcl` 解码、原生 `variable`/`locals`、`for_each`/`depends_on`/`precondition`/`dynamic`（经 `golden.MetaAttributeNames` / `golden.MetaNestedBlockNames` 过滤）与 DAG 能力；
> 2. **Speed 0 领域纯度铁律**：`internal/actor/{gate,timeout,reflex}/domain` 100% 受 Stage 1 `tools/hookspurity`（`HP001`–`HP005`）守护，严禁 `time.Now()`、随机数、网络 I/O、并发原语或可变服务字段；
> 3. **零 `nib` 核心与本地 Fail-Closed**：所有 Stage 2 代码位于 `internal/lang/` 与 `internal/actor/*/domain`，零 `nib` 导入、零 CGo；本地无 `nib` 模式下遇到 `task` 或复杂执行原语必须编译期 Fail-Closed；
> 4. **全量门禁收口**：每片完成前默认模式 `go run ./scripts/check-go-quality.go` 须保持热态增量 `<= 60s`，提交前运行 `go run ./scripts/check-go-quality.go --full` 全仓绿灯收口。

---

## 1. Stage 2 边界（做什么 vs 绝对不做什么）

- **Stage 2 目标**：
  1. **`.nerv.hcl` 编译器前端与静态门禁（`internal/lang/`，`010`–`015`）**：基于 `golden` 完整解析 `nerv`（含 `required_providers` 与 `retire`）、`provider`、`4 + 3` 原语块（`signal`/`judge`/`task`/`reflex` + `gate`/`timeout`/`neuron`），实施 `Event<T>`/`State<T>`/`Result<T>`/`Answer` 静态类型系统、`rising`/`falling`/`changed` 边沿函数、七项静态编译门禁 `[NERV001]`–`[NERV007]`，并编译输出确定性、零明文密钥的 `.nervplan` 计划归档；
  2. **三大核心 Speed 0 纯领域归约内核（`internal/actor/{gate,timeout,reflex}/domain`，`016`–`018`）**：实现 `Gate` 连接半格 + Kleene 三值逻辑派生 + 24 排列乱序收敛、`Timeout` 持续状态超时与清零撤防、`Reflex` 六元组因果 + 三级 `require` 重验 + 撤权在途回执吸收与 `Unknown -> Reconciling` 状态机。
- **Stage 2 严禁触碰的范围（Out of Scope）**：
  - 不编写 `contracts/actors/*_spec.go` TLA+ 规约或生成 `*_actor.gen.go`（留给 Stage 3）；
  - 不实现 `internal/replay`（`ReplayHarness`）或顶层 `cmd/nerv` CLI（留给 Stage 3）；
  - 不实现 `NeuronActor` 弱信号积分器领域内核（留给 Step 6）；
  - 不实现真实 GitHub/`sofa` HTTP 采集器或动作插件（留给 Step 2–3）。

---

## 2. Stage 2 统一源码目录布局

```text
nerv/
└── internal/
    ├── lang/
    │   ├── loader.go              # [010] *.nerv.hcl 确定性目录加载、golden.BaseConfig 与 OverrideFunctions 注入
    │   ├── schema_registry.go     # [010] ProviderSchema 元数据注册表（支撑双标签 signal/judge/task/reflex 强类型校验与执行分级）
    │   ├── block_header.go        # [010] nerv（required_providers + retire）与 provider 块解码
    │   ├── block_external.go      # [011] signal / judge / task / reflex（含 require）四大插件块解码与 Schema 校验
    │   ├── block_kernel.go        # [012] gate / timeout / neuron 三大内核原语块解码
    │   ├── types.go               # [013a] DecodeLocals、SymbolTable、6 类 EvalScope 统一寻址与静态类型/污点推导
    │   ├── functions.go           # [013b] OverrideFunctions（rising/falling/changed/prob_above/band_noul/match_answer/score_above）与 [NERV002]/[NERV003]
    │   ├── diagnostics.go         # [014] Diagnostic / ValidateResult 与 [NERV001]/[NERV004]/[NERV005]/[NERV006]/[NERV007]
    │   ├── plan.go                # [015] CompiledPlan 全量冻结 DTOs、CompileDir/CompileModule 与同步环检测
    │   └── plan_archive.go        # [015] ComputePlanRevision SHA-256 与 .nervplan 原子读写/防篡改校验
    └── actor/
        ├── gate/domain/           # [016] 纯 Speed 0 连接半格（含 latest_by_revision conflict）、Kleene 三值逻辑与 GC 豁免
        ├── timeout/domain/        # [017] 纯 Speed 0 持续状态计时（while/after/repeat_every）、撤防清零与撤权终止
        └── reflex/domain/         # [018] 纯 Speed 0 六元组因果、三级 require 重验、撤权在途吸收与 Unknown->Reconciling
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S010["010: lang loader + golden + header/provider<br/>(SWU = 11)"] --> S011["011: 4 external blocks (signal/judge/task/reflex)<br/>(SWU = 10)"]
    S010 --> S012["012: 3 kernel blocks (gate/timeout/neuron)<br/>(SWU = 11)"]
    S011 --> S013a["013a: DecodeLocals + SymbolTable + 6-case EvalScope<br/>(SWU = 8)"]
    S012 --> S013a
    S013a --> S013b["013b: OverrideFunctions + [NERV002]/[NERV003]<br/>(SWU = 8)"]
    S013b --> S014["014: static gates NERV001/004/005/006/007<br/>(SWU = 11)"]
    S014 --> S015["015: CompiledPlan IR & .nervplan archive<br/>(SWU = 12)"]
    S016["016: gate/domain lattice + Kleene + 24-perm<br/>(SWU = 11)"]
    S017["017: timeout/domain duration guard<br/>(SWU = 9)"]
    S018["018: reflex/domain 3-level require & reconcile<br/>(SWU = 10)"]
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`010`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`*.nerv.hcl` 加载、`golden` 元数据、`ProviderSchema`、`nerv`/`retire`/`provider` 解码与对抗测试) |
| **`011`** | 4 | 2 | 0 | 4 | 0 | **10** | M | Tier 1 (`signal`/`judge`/`task`/`reflex` + `require` + 强类型 Schema 校验与对抗测试) |
| **`012`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (`gate` 四段式/`timeout`/`neuron` 解码、非法嵌套/缺必填块拒绝与对抗测试) |
| **`013a`** | 3 | 2 | 0 | 3 | 0 | **8** | S | Tier 1 (`DecodeLocals`、`SymbolTable`、6 类 `EvalScope`、`gate` 作用域/环检测与静态类型/污点推导) |
| **`013b`** | 3 | 2 | 0 | 3 | 0 | **8** | S | Tier 1 (`OverrideFunctions` 7 函数与 `[NERV002]`/`[NERV003]` 含 `locals`/`on`∪`when` 全反例矩阵) |
| **`014`** | 5 | 2 | 0 | 4 | 0 | **11** | M | Tier 1 (`[NERV001]`/`[NERV004]`/`[NERV005]`/`[NERV006]`/`[NERV007]` + 无 `nib` Fail-Closed 全反例矩阵) |
| **`015`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`.nervplan` 确定性 SHA-256、依赖拓扑、同步环拒绝、零明文密钥校验与篡改拦截) |
| **`016`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (`hookspurity` 0 告警 + 6 种半格运算 + `conflict` + Kleene 三值逻辑 + **24 排列乱序收敛测试**) |
| **`017`** | 3 | 2 | 0 | 4 | 0 | **9** | M | Tier 1 (`hookspurity` 0 告警 + `while` 抖动清零、`after`/`repeat_every`、逻辑时钟与撤权零幽灵报警) |
| **`018`** | 3 | 2 | 0 | 5 | 0 | **10** | M | Tier 1 (`hookspurity` 0 告警 + 六元组 + 三级 `require` + 撤权在途回执 100% 吸收 + `Unknown->Reconciling`) |
