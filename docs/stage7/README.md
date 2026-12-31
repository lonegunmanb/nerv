# 阶段七（Stage 7）开发总纲：Speed 1 `judge` 概率裁判、`Constitution` 出境门禁、`shadow` 影子双跑与 `cutover` 热更新（Step 5）

> **面向开发 Agent 的强制阅读说明**：
> Stage 7 包含 **6 个按序递进的微切片（`047`–`052`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的 **Step 5（Speed 1 纯网络 API 概率裁判 `judge` + `Constitution` 数据出境隐私门禁 + `shadow` 影子双跑对账 + 同 `unitID` `cutover` 生产热更新，仍 100% 零 `nib`、数据库无关、零 TLA+ 漂移）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲、对应编号的分片蓝图以及 [docs/architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §3 & §6.2**，严守以下四条铁律：
> 1. **Speed 0 / Speed 1 绝对锁外隔离**：所有 `judge` 网络推理必须在 Speed 1 独立异步评估池（`internal/runtime/judgepool`）锁外执行，**严禁在任何 Actor 回合锁或引擎互斥锁内调用 `JudgeEvaluator`**；
> 2. **`Answer` 显式拆包与五态 Fail-Closed**：`Abstain` / `Timeout` / `Error` / `Stale` 绝不可伪装成 `true` 或高置信度放行；低置信度必须走安全刹车分支（`[NERV003]`）；
> 3. **隐私出境零妥协**：`private` / `VaultFence` 目录下的事件数据严禁在未显式白名单授权时外发至第三方云端模型 API；
> 4. **100% 数据库无关与零 `nib` 核心**：仅依赖 `internal/store.Store`，严禁硬编码 SQLite 或导入 `nib`；默认 `go run ./scripts/check-go-quality.go` 保持热态增量 `<= 60s`（三大 TLA+ 证明 0s 跳过）。

---

## 1. Stage 7 边界（做什么 vs 绝对不做什么）

- **Stage 7 目标**：
  1. **三族 `Answer` 胶囊、五态结果信封与 `Constitution` 出境门禁（`047`）**：在 `internal/protocol` 冻结 `ProbAnswer`/`ClassAnswer`/`ScoreAnswer` 与 `JudgeResultEnvelope`，在 `internal/spi` 冻结 `JudgeEvaluator` SPI，在 `internal/policy` 落地纯函数 `Constitution` 出境策略与脱敏门禁；
  2. **Speed 1 锁外异步评估池与引擎接线（`048`）**：落地带并发限流、超时、输入去重缓存与 `JudgeOutcomeStale` 过期检测的 `internal/runtime/judgepool`，并在 `internal/runtime/engine/judge_wire.go` 接入 `judge.*.completed` / `judge.*.answer` 求值与持久化遥测；
  3. **`providers/typesafe` 纯网络 API 概率裁判（`049`）**：实现纯 HTTP API 驱动的 `typesafe_noul`（支持并行独立多问题）、`typesafe_choice` 与 `typesafe_score`（锁定模型快照 `[NERV001]`，100% 基于 `httptest` 单测零公网请求）；
  4. **`shadow` 影子双跑与对账 API/视图（`050`）**：支持 `judge` 块 `shadow = true` / `shadow_of`，保证影子链路零外部 `reflex` 副作用，持久化一致率/分歧记录并暴露权限裁剪 REST 与轻量 WebUI 面板；
  5. **同 `unitID` `cutover` 神经热更新（`051`）**：支持 `nerv watch update` 与 `PUT /api/v1/units/{id}/source`，离线校验通过后递增 `AuthzEpoch` 安全作废旧未决 `gate`/`timeout`、100% 保留在途 `reflex` 回执与 `cooldown` 冷却期、差量启停 `signal` 采集器；
  6. **Step 5 端到端闭环验收（`052`）**：以假 GitHub + 假 `typesafe` HTTP 服务跑通野生 Issue 语义分诊、低置信度安全刹车、隐私出境拦截、影子双跑与 `cutover` 热更新全链路验收。
- **Stage 7 严禁触碰的范围（Out of Scope）**：
  - 不实现 `NeuronActor`、盲区蓄水池或 `erya`/`r42` Provider（留给 Step 6 / Stage 8）；
  - 不实现 `adapters/nib/`、`nib_go_eval` / `nib_rust_eval` 或本地 GPU/ONNX 推理（留给 Step 7）。

---

## 2. Stage 7 统一源码目录布局

```text
nerv/
├── internal/
│   ├── protocol/judge.go                   # [047] ProbAnswer/ClassAnswer/ScoreAnswer + 五态 JudgeResultEnvelope
│   ├── spi/judge.go                        # [047] JudgeRequest/JudgeEvaluator SPI（含 ExecutionClass 与模型锁校验）
│   ├── policy/constitution.go              # [047] 纯函数 Constitution 数据出境、目录隐私边界与脱敏门禁
│   ├── lang/
│   │   ├── block_external.go               # [050] judge 块增量支持 shadow / shadow_of
│   │   └── plan.go                         # [050] PlanExternalNode.{Shadow,ShadowOf}
│   ├── runtime/
│   │   ├── judgepool/pool.go               # [048] Speed 1 锁外并发评估池（限流/超时/去重/Stale 检测/出境门禁）
│   │   ├── shadow/recorder.go              # [050] 影子双跑记录器（零副作用、一致率与分歧样本持久化）
│   │   ├── engine/
│   │   │   ├── judge_wire.go               # [048] Engine 接入 Speed 1 JudgePool 与 completed/answer 回流
│   │   │   └── cutover.go                  # [051] 同 unitID cutover 热更新（AuthzEpoch 递增/保在途/保 cooldown）
│   │   └── watch/manager.go                # [051] watch.Manager.UpdateUnit 离线校验与原子覆写
│   ├── server/
│   │   ├── shadow_handlers.go              # [050] /api/v1/shadow/summary 与 /api/v1/shadow/diffs（权限裁剪）
│   │   └── dir_handlers.go                 # [051] PUT /api/v1/units/{id}/source（CanOperate + 二次确认）
│   └── cli/
│       ├── root.go                         # [052] DefaultProviderRegistry 注册 typesafe.NewProvider()
│       ├── server.go                       # [051, 052] planAwareUnitLoader.CutoverUnit/ResolveJudge 与 JudgePool/Shadow 装配
│       ├── watch.go                        # [051] nerv watch update <unit-id> <file.nerv.hcl>
│       └── step5_e2e_test.go               # [052] Step 5 里程碑全链路 E2E 验收
├── providers/typesafe/                     # [049] 纯网络 API 概率裁判 Provider (typesafe_noul/choice/score)
└── web/src/components/ShadowPanel.vue      # [050] 轻量影子对账视图与 judge ◇ 三段概率条增强
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S047["047: Answer/Judge SPI + Constitution 出境门禁<br/>(SWU = 11)"] --> S048["048: Speed 1 JudgePool + Engine 接线<br/>(SWU = 12)"]
    S047 --> S049["049: providers/typesafe API 概率裁判<br/>(SWU = 11)"]
    S048 --> S050["050: shadow 影子双跑 + 对账 API/面板<br/>(SWU = 12)"]
    S049 --> S050
    S048 --> S051["051: 同 unitID cutover 生产热更新<br/>(SWU = 12)"]
    S050 --> S052["052: Step 5 分诊/影子/cutover E2E<br/>(SWU = 11)"]
    S051 --> S052
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`047`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`Answer` 三族边界/NaN/求和校验、五态信封、`Constitution` `private`/`VaultFence` 阻断与脱敏) |
| **`048`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`JudgePool` 锁外并发限流/超时/去重/`JudgeOutcomeStale` + `Engine` `judge.*.completed` 安全刹车) |
| **`049`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` 并行 `typesafe_noul`、`typesafe_choice`、`typesafe_score` 与 `429`/畸形 JSON Fail-Closed) |
| **`050`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`shadow` 零副作用静态+运行期隔离、一致率统计、`ResponseRecorder` 零泄露与 Vitest 面板测试) |
| **`051`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`cutover` 删/重命名节点零孤儿、保在途 `reflex` 回执、保 `cooldown`、非法新文件零扰动回滚) |
| **`052`** | 3 | 4 | 0 | 4 | 0 | **11** | M | Tier 1 (Step 5 假 GitHub + 假 `typesafe` + SQLite 冷重启 + 隐私出境 + `shadow` + `cutover` 全链路 E2E) |
