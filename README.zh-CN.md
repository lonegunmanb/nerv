# nerv

> [English](./README.md) | 中文版

**nerv** 是 **The Machine** 的自主神经系统与持续感知控制面。

与 [sofa](https://github.com/lonegunmanb/sofa)（自动化软件黑灯工厂）、[r42](https://github.com/lonegunmanb/r42)（证据驱动研究实验室）以及 `nib`（共享分布式执行底座）这类“任务抵达终态即退出”的**有穷执行系统**不同，**nerv** 面向无穷事件流 7×24 小时持续运行且零重型大模型常驻开销：即使战略主脑 `Cortex` 连续休眠一个月，`nerv` 仍能持续观测外部信号、通过连接半格归并异步乱序事实、盯住状态持续超时承诺、随时间积分弱信号线索，并在满足 `Constitution` 授权门禁时自动触发确定性响应，或按需唤醒 `Cortex`、`sofa`、`r42` 与 [erya（尔雅）](https://github.com/lonegunmanb/erya)。

> **项目状态**：已完成 GitHub Spec Kit（SDD）仓库初始化、项目宪章 `v1.2.1` 定稿，以及 **Stage 1**（`001a`, `001b`, `002`–`009`：L0 `< 60s` Go 质检门禁、SPI/协议契约、受控 Actor 运行时、本地 SQLite/CAS 持久化与 Go/TLA+ 双端形式化工具链）全部蓝图冻结与独立对抗审查，已就绪进入逐片 SDD 实施阶段。

---

## 核心架构特性

1. **`4 + 3` 类 Terraform 双层声明式原语（基于 `golden`）**
   - **四大外部插件块**（`<block> "<provider>_<type>" "<name>"`）：
     - `signal`（`Event<T>`）：持续感知输入源，内置可信身份 + `OperationID` 双标记回声过滤（`self_origin`）与 `> 4 KiB` Claim-Check 自动卸载。
     - `judge`（`Result<T>`）：Speed 1 无副作用语义判别器（锁定精确模型快照、支持并行独立 `Noul`/`Choice`/`Score`，强制显式拆包 `Answer` 胶囊）。
     - `task`（`Result<T>`）：Speed 2 单跳只读上下文补齐短任务（硬上限 `<= 120s`），严格卸载至 `nib` 执行。
     - `reflex`（`Event<T>` 回执）：Speed 2 原子外部副作用动作，具备插件强类型 Schema、内置幂等档位（`idempotent` / `reconcilable` / `non_replayable`）与提交前三级 `require` 重验。
   - **三大内核状态与时间原语**（`<block> "<name>"`）：
     - `gate`（`State<T>`）：分片连接半格物化视图门控（`on` → `merge` → `derived` → `gc`），数学上免疫任意网络乱序与重复投递。
     - `timeout`（`State<T>` + `.expired`）：持久化状态超时守卫（`while` + `after` + 可选 `repeat_every`），`while` 中途跌回 `false` 当场撤防清零。
     - `neuron`（`State<T>`）：正负双通道漏水积分器，基于 `EvidenceKey` 最小时间锚点做指数折现，冷却仅节流昂贵动作、绝不静音感知写入 `erya`。

2. **三速执行隔离与 100% 离线可用的 Speed 0 确定性内核**
   - **Speed 0（`< 5ms`）**：纯内存确定性 Actor 状态归约（`GateActor`、`TimeoutActor`、`ReflexActor`、`NeuronActor`），严禁外部网络 I/O、业务写副作用与 `time.Now()`（由 `tools/hookspurity` `HP001`–`HP005` 静态封死），支持经 `ReplayHarness` 在本地单进程千倍速确定性回放验收。
   - **Speed 1（`70ms–500ms`）**：锁外无业务写副作用的异步语义判别与向量编码。
   - **Speed 2（`1s–数分钟`）**：隔离的外部副作用与沙箱任务，全程由六元组因果信封 `{ ResourceKey, EventID, OperationID, PlanRevision, SnapshotRevision, AuthzEpoch }`、同 Actor 回合原子 Outbox 与远端原子条件写入（`expected_head_sha`、`If-Match`）保驾护航。

3. **核心零 `nib` 耦合与复杂/长耗时执行严格卸载给 `nib`**
   - `nerv` 核心代码（`cmd/nerv`、`internal/`、`pkg/`、`providers/`）**零 `nib` 编译依赖**（由 `.golangci.yml` `depguard` 静态强制），通过三大纯标准库 SPI 解耦运行时：`CollectorHost`、`ActionRunner`、`BlobStore`。
   - **严格的本地执行红线**：`nerv` 自身仅执行确定性 Speed 0 状态归约与轻量纯网络 HTTP/gRPC I/O（包括持续轻量 HTTP/gRPC 轮询、流式订阅及有界 API 调用）。凡涉及复杂执行能力或重型/长耗时计算（沙箱、Shell/子进程/容器、重型 SDK/无头浏览器、本地 ML 推理、`<= 120s` 沙箱 `task`）**一律卸载给 `nib`**（通过 `adapters/nib/` 挂载；未挂载时 Fail-Closed 直接拒绝，绝不在 `nerv` 内偷建本地 Shell/容器执行器）。

4. **七项编译期静态门禁（`[NERV001]`–`[NERV007]`）**
   - `[NERV001]` 禁用浮动模型别名（如 `*-latest`），强制锁定精确模型快照版本。
   - `[NERV002]` `Event<T>` / `State<T>` / `Result<T>` 静态隔离，`State` 必须经 `rising()` / `falling()` / `changed()` 显式提边沿。
   - `[NERV003]` `Answer` 概率胶囊强制经 `prob_above`、`band_noul` 或 `match_answer` 显式拆包并处理 `"uncertain"`。
   - `[NERV004]` Speed 0 纯洁性检查（`gate` 与 `locals` 禁用 `time.Now()`、随机数与网络函数）。
   - `[NERV005]` `task` 单跳只读约束（硬超时 `<= 120s`，禁止绑定写副作用插件）。
   - `[NERV006]` 密钥零明文门禁（强制 `SecretRef`）。
   - `[NERV007]` `gate.merge` 半格收敛门禁（仅允许 `max_time`、`min_time`、`max`、`min`、`set_union` 及带同版本异参 `conflict` 检测的 `latest_by_revision`）。

5. **Model-First 形式化验证与 `< 60s` Go 质检门禁**
   - 核心 Actor 控制协议（`contracts/actors/*_spec.go`）由 `tools/specgen` 同源双生成零反射 Go（`*_actor.gen.go`）与 TLA+（`verification/tla/generated/*.tla`），配合 LF 归一化 SHA-256 的 `proofs.lock.json` 缓存实现**已验证未变更模型 0s 跳过**（并由 `tools/formallock` 静态守卫，杜绝绕过缓存的慢测试）。
   - 单一跨平台 Go 质检门禁（`go run ./scripts/check-go-quality.go`）在热态增量 **`<= 60s`** 预算内统一执行 LF `gofmt`、`go vet`、`.golangci.yml`（`funlen <= 80`、`gocognit <= 30`、`tmgocheck`、零 CGo、核心零 `nib`）、`hookspurity`、`deadcode`、`formallock`、带 `15s` 单测预算的 `tools/slowtest` 与按需 TLA+ 验证。

---

## 七步递进实施路线图

| 阶段 | 核心交付范围 | 关键里程碑 |
| :--- | :--- | :--- |
| **Step 1** | 离线确定性内核、`golden` 编译器（`[NERV001]`–`[NERV007]`）、`GateActor`/`TimeoutActor`/`ReflexActor`、`specgen` + TLA+、`ReplayHarness` | 喂入 24 种乱序 JSONL 事件流运行 `nerv replay`，毫秒级断言状态收敛与动作序列（零网络、零 `nib`） |
| **Step 2** | `LocalCollectorHost`、`LocalActionRunner`、`.nerv/watches/` 一次性神经托管归档、`nerv-provider-github` 与 `nerv-provider-sofa` | 首次真机打通 `GitHub Issue → nerv --dev → sofa Run` 单向接单与 2h 超时看门狗 |
| **Step 3** | `nerv-provider-github` PR/Checks/Review 聚合轮询 + 携带 `expected_head_sha` 的 CAS `github_merge_pr` | 点亮完整无人值守软件工厂 1.0（`Issue 指令 → sofa PR → CI + 独立审查 + 标签 → 自动 Squash Merge`） |
| **Step 4** | 观测 REST/WebSocket 控制面 + 内嵌 Vue 3 WebUI 驾驶舱（`internal/webui` `go:embed`，经 Google Stitch 设计定稿，零 `nib`） | 浏览器实时一览活跃/退役神经总数、正运行到一半的 `gate`/`timeout`/`reflex` 状态、`conflict`/人工裁决队列与实时事件流 |
| **Step 5** | Speed 1 纯网络 API `judge` 异步池、`nerv-provider-typesafe`、`Constitution` 数据出境门禁与 `shadow` 影子评测（仍零 `nib`） | 跑通野生 GitHub 新 Issue 自动语义分诊、低置信度安全刹车打标与直接 API 分流 |
| **Step 6** | `NeuronActor` 弱信号积分、`Active`/`Dormant`/`Resolved` 生命周期、盲区蓄水池采样与 `erya`/`r42` 联动（仍零 `nib`） | 7×24 突发信号驱动 `erya` 信念更新（含辟谣吸收）与按叙事冷却唤醒 `r42` 深研 |
| **Step 7** | 独立模块 `adapters/nib/`（`NibCollectorHost`、`NibActionRunner`、`nerv-provider-nib`、`dedicated:nerv` 污点、`<= 120s` 沙箱 `task` 与本地 ML `judge`） | 最晚接入 `nib`：内核零改动切换至分布式 Worker 池，解锁沙箱 `task` 与 `nib_run_task` |

---

## 核心文档与 SDD 开发规范

- **系统架构设计文档**：[docs/architecture/nerv-v2.3.md](./docs/architecture/nerv-v2.3.md)
- **项目宪章**：[.specify/memory/constitution.md](./.specify/memory/constitution.md)（`v1.2.1`）
- **工作区工程规范**：[AGENTS.md](./AGENTS.md)
- **Stage 1 分片蓝图（`001a`–`009`）**：[docs/stage1/README.md](./docs/stage1/README.md)

本项目严格遵循 **GitHub Spec Kit** 规格驱动开发流程（`/speckit-specify` → `/speckit-plan` → `/speckit-tasks` → `/speckit-implement`）、量化微切片门禁（`SWU <= 12`）与 Red-First 对抗性 TDD。

## 许可证

MIT — 详见 [LICENSE](./LICENSE)。
