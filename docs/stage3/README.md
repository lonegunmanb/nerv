# 阶段三（Stage 3）开发总纲：L2 TLA+ Model-First 业务 Actor、`ReplayHarness` 与 `cmd/nerv` CLI（Step 1 闭环）

> **面向开发 Agent 的强制阅读说明**：
> Stage 3 包含 **6 个按序递进的微切片（`019`–`024`，每片严格 `SWU <= 12`）**，完成后即彻底点亮七步路线图的 **Step 1（离线确定性内核与 `ReplayHarness`，零网络、零 `nib`）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲与对应编号的分片蓝图**，严守以下四条铁律：
> 1. **一 Actor 一分片，Model-First 先证后用**：`GateActor`（`019`）、`TimeoutActor`（`020`）、`ReflexActor`（`021`）各自独立成片，先写 `contracts/actors/*_spec.go`，由 Stage 1 `tools/specgen` 双生成 Go 与 TLA+，并经真实 `tlc2.TLC` 写入 `verification/tla/generated/proofs.lock.json`（默认严禁 `--force`）；
> 2. **唯一交付二进制 `cmd/nerv`**：分片 `024` 首次创建顶层 `cmd/nerv/`（`validate`/`plan`/`replay`），严禁在 `cmd/` 下新增任何第二个二进制；
> 3. **100% 离线确定性与零 `nib` 核心**：`internal/replay` 严格基于独立单调逻辑时钟 `(SeqNo, LogicalNow)`（不假设跨采集器 `ObservedAt` 单调递增），零网络 I/O、零 `time.Now()`、零 `nib` 导入；
> 4. **全量门禁收口**：默认 `go run ./scripts/check-go-quality.go` 保持热态增量 `<= 60s`（已验证 TLA+ 模型 0s 跳过），提交前运行 `go run ./scripts/check-go-quality.go --full` 全绿收口。

---

## 1. Stage 3 边界（做什么 vs 绝对不做什么）

- **Stage 3 目标**：
  1. **三大核心 TLA+ Model-First Actor（`019`–`021`）**：基于 Stage 2 的纯领域内核（`016`–`018`）与 Stage 1 的 `tools/specgen` + `tlcrunner`，交付 `GateActor`、`TimeoutActor`、`ReflexActor` 的受控状态机规约、生成 Go 代码、TLA+ 模型与 `proofs.lock.json` 证明锁定；
  2. **离线确定性回放引擎（`022`–`023`）**：构建 `internal/replay` 纯表达式求值器与 `ReplayHarness`（独立逻辑时钟 `(SeqNo, LogicalNow)`、JSONL 事件流加载、`FakeActionRunner`、`nerv { retire }` 单元退役墓碑生命周期），毫秒级完成 24 排列乱序事件流端到端收敛验证；
  3. **唯一用户 CLI（`024`）**：基于 `spf13/cobra` 交付 `cmd/nerv` 与 `internal/cli`（`nerv validate`、`nerv plan`、`nerv replay`），贯通 `.nerv.hcl` → `.nervplan` → 离线乱序回放闭环。
- **Stage 3 严禁触碰的范围（Out of Scope）**：
  - 不实现真实 HTTP/GitHub/`sofa` 采集器或动作插件（留给 Step 2–3）；
  - 不实现 `nerv server --dev` HTTP/WS 控制面与内嵌 WebUI（留给 Step 2 & Step 4）；
  - 不实现 Speed 1 `judge` 异步池或 `NeuronActor`（留给 Step 5–6）；
  - 不引入 `nib` 适配器（留给 Step 7）。

---

## 2. Stage 3 统一源码目录布局

```text
nerv/
├── cmd/
│   └── nerv/
│       └── main.go                         # [024] 唯一用户交付二进制入口 (validate / plan / replay)
├── contracts/
│   └── actors/
│       ├── gate_spec.go                    # [019] GateActor Model-First 规约
│       ├── timeout_spec.go                 # [020] TimeoutActor Model-First 规约
│       └── reflex_spec.go                  # [021] ReflexActor Model-First 规约
├── verification/
│   └── tla/
│       └── generated/
│           ├── Gate.{tla,cfg}              # [019] specgen 生成的 GateActor TLA+ 模型
│           ├── Timeout.{tla,cfg}           # [020] specgen 生成的 TimeoutActor TLA+ 模型
│           ├── Reflex.{tla,cfg}            # [021] specgen 生成的 ReflexActor TLA+ 模型
│           └── proofs.lock.json            # [019-021] LF 归一化 SHA-256 TLC 证明锁缓存
└── internal/
    ├── actor/
    │   └── gen/
    │       ├── gate/                       # [019] gate_actor.gen.go + 集成/形式化测试
    │       ├── timeout/                    # [020] timeout_actor.gen.go + 集成/形式化测试
    │       └── reflex/                     # [021] reflex_actor.gen.go + 集成/形式化测试
    ├── replay/
    │   ├── eval.go                         # [022] CompiledPlan 纯确定性 Speed 0 表达式求值器
    │   ├── jsonl.go                        # [023] (SeqNo, LogicalNow) JSONL 事件/Tick 流解析器
    │   ├── fake_runner.go                  # [023] 可故障注入的 FakeActionRunner (含 409 / Lost / Reconcile)
    │   └── harness.go                      # [023] ReplayHarness 编排引擎 + nerv { retire } 退役生命周期
    └── cli/
        ├── root.go                         # [024] Cobra 根命令、统一退出码 (0/1/2) 与输出通道注入
        ├── validate.go                     # [024] nerv validate [dir] [--nib] [--json]
        ├── plan.go                         # [024] nerv plan [dir] --out <file.nervplan> [--nib] [--json]
        └── replay.go                       # [024] nerv replay --plan <file> --events <jsonl> [--json]
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S019["019: GateActor spec + gen + TLC<br/>(SWU = 12)"] --> S023["023: ReplayHarness + FakeRunner + retire<br/>(SWU = 12)"]
    S020["020: TimeoutActor spec + gen + TLC<br/>(SWU = 12)"] --> S023
    S021["021: ReflexActor spec + gen + TLC<br/>(SWU = 12)"] --> S023
    S022["022: CompiledPlan 纯确定性表达式求值器<br/>(SWU = 11)"] --> S023
    S023 --> S024["024: cmd/nerv CLI (validate/plan/replay)<br/>(SWU = 11)"]
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`019`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (`MemHarness`/`InMemoryBus`) + `//go:build formal` TLC 证明与负控 + `proofs.lock.json` |
| **`020`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (`MemHarness`/`InMemoryBus`) + `//go:build formal` TLC 证明与负控 + `proofs.lock.json` |
| **`021`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (`MemHarness`/`InMemoryBus` + `EffectsCall`) + `//go:build formal` TLC 证明与负控 + `proofs.lock.json` |
| **`022`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (全原语表达式求值、Kleene 三值、6 半格与 7 内置函数纯单测 + 5 探针对抗矩阵) |
| **`023`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`ReplayHarness` 24 排列乱序收敛、超时报警、CAS 409/`retire` 自毁闭环 `< 10ms`) |
| **`024`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`SetArgs`/`SetOut`/`SetErr` CLI 契约 + v2.3 §5.2/§5.3/§5.6 端到端 Step 1 里程碑验收) |
