# 分片 050：`shadow` 影子双跑框架、对账 REST API 与轻量影子面板

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §6.2、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §2–§3、[../stage6/040-server-auth-and-directory-rest-api.md](../stage6/040-server-auth-and-directory-rest-api.md) 以及 [047](./047-judge-answer-protocol-and-constitution-egress.md)–[049](./049-provider-typesafe-api-judge.md)。
> **前置依赖**：Stage 6（`040` `internal/server`、`043` `web/`）、Stage 7（`047`–`049`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片交付 **双保险零副作用的 `shadow` 影子双跑与对账体系**（编译期 + 运行期双层隔离，100% 数据库无关、零 `nib`、零 TLA+ 变更），让团队可以在不触碰真实外部写动作的前提下，用线上真实事件流量并行评测新模型或新 prompt：

1. **`internal/lang` `shadow` / `shadow_of` 编译期零副作用门禁**：
   - 在 `block_external.go` 的 `decodeExternalKernelAttr` 与 `isExternalNonBusinessAttr` 同步放行 `KindJudge` 可选属性 `shadow`（静态 bool，默认 `false`）与 `shadow_of`（静态 string，如 `"judge.typesafe_choice.triage_kind"`），写入 `PlanExternalNode.{Shadow, ShadowOf}`（`omitempty` 保持 Stage 2–6 `.nervplan` SHA-256 零漂移！）；
   - **编译期双校验（`diagnostics.go`）**：
     - `shadow` 须为静态 bool 字面量、`shadow_of` 须为非空白静态 string 字面量；声明 `shadow = true` 必须提供 `shadow_of`、声明 `shadow_of` 必须 `shadow = true`；`shadow_of` 必须指向同模块内已存在的**非影子主 `judge`**（严禁自引用与链式影子指向另一个 `shadow = true` 块！）；
     - **零副作用硬门禁（含经 `locals` 传递引用！）**：复用 `plan.go` 的 `collectBlockRefs(mod.Locals, expr)`，拒绝 `gate`、`timeout`、`reflex`、`task`、`neuron`、`nerv.RetireRules`、`depends_on` 及任何其他 `judge` 块**直接或经 `locals` 间接**引用任意 `shadow = true` 的 `judge` 块！
2. **数据库无关影子双跑记录器与引擎接线（`internal/runtime/shadow/recorder.go`、`internal/runtime/engine/{engine.go,judge_wire.go}`）**：
   - `shadow.Recorder` 通过 `store.Store.StateManager("judge_shadow", ...)` 持久化累计 `ShadowSummary`（总对比数、一致数、分歧数、精确整数总延迟 `TotalPrimaryLatencyMS`/`TotalShadowLatencyMS`、一致率与累计影子成本）与最近 `100` 条有界环形缓冲 `[]ShadowDiffRecord`；
   - `engine/judge_wire.go` 运行期第二道防线：`node.Shadow == true` 的 `judge` **绝不派发 `.completed` 至任何下游 Actor/Reflex**；`shadowPending` 按 5 元组 `(unitID, primaryJudgeAddr, shadowJudgeAddr, resourceKey, eventID)` 建键（支持同一主 `judge` 同时挂载多个影子 `judge` 零冲突！），双方均完成且均非 `JudgeOutcomeStale` 时自动调用 `Recorder.RecordComparison` 落盘对账！
3. **权限裁剪影子对账 REST API 与轻量 WebUI 面板（`internal/server/{shadow_handlers.go,server.go}`、`web/src/components/ShadowPanel.vue`、`web/src/views/TopologyView.vue`）**：
   - `GET /api/v1/shadow/summary?dir=...&unit_id=...` 与 `GET /api/v1/shadow/diffs?unit_id=...&shadow_judge=...&limit=...` 挂载于 `server.go` `apiMux`（`ShadowReader == nil` 返回 `503`），复用 `040` `resolveDirAccess`，无权直访返回字节级一致的 `404`；
   - `ShadowPanel.vue` 严格遵循 `DESIGN.md` 深海夜航蓝 HUD（`0px` 零圆角、`tabular-nums`），真实挂载于 `TopologyView.vue` 右侧固定检视窗（不膨胀顶栏导航）并配备独立 Vitest 单测 `web/src/__tests__/shadow_panel.spec.ts`。

- **绝对禁止事项**：
  - **严禁**让 `shadow = true` 的 `judge` 触发任何 `reflex`、修改 `gate`/`timeout` 状态或污染 `cooldown`；
  - **严禁**在 `internal/runtime/shadow/`、`internal/runtime/engine/` 或 `internal/server/` 的**非测试源码**中导入 SQLite 或 `nib`；
  - **严禁**在 `shadow_handlers_test.go` 启动真实 TCP `httptest.NewServer`（统一使用 `httptest.ResponseRecorder`）。

---

## 2. 精确文件清单（共 13 个文件，禁止增删改名）

| 操作 | 相对路径 | 所属端 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Modify | `internal/lang/block_external.go` | Go | `KindJudge` 在 `decodeExternalKernelAttr` 与 `isExternalNonBusinessAttr` 解码可选 `shadow`/`shadow_of` |
| Modify | `internal/lang/plan.go` | Go | `PlanExternalNode` 增量添加 `Shadow bool` 与 `ShadowOf string`（`omitempty`） |
| Modify | `internal/lang/diagnostics.go` | Go | 校验 `shadow`/`shadow_of`（禁自引/链式影子）并用 `collectBlockRefs` 拦截直接与经 `locals` 间接引用 |
| Create | `internal/runtime/shadow/recorder.go` | Go | `ShadowSummary`/`ShadowDiffRecord`/`Recorder`（整数延迟和、每键通道信号量、100 条有界缓冲与 `store.Store` 持久化） |
| Create | `internal/runtime/shadow/recorder_test.go` | Go | 跨三族 `Answer` 一致性判定、100 条有界淘汰、SQLite 冷重启恢复与编译期直接/间接拦截单测 |
| Modify | `internal/runtime/engine/engine.go` | Go | `EngineConfig` 增量添加可选 `ShadowRecorder` 及 `Engine` 影子配对字段 |
| Modify | `internal/runtime/engine/judge_wire.go` | Go | 影子 `judge` 零下游派发并按 `(unitID, primaryAddr, shadowAddr, key, eventID)` 多影子配对落盘 |
| Create | `internal/server/shadow_handlers.go` | Go | `ShadowReader` 窄接口、`ShadowHandler`（`/api/v1/shadow/summary`、`/api/v1/shadow/diffs`、`503` 空实现）与 `RegisterShadowRoutes` |
| Modify | `internal/server/server.go` | Go | `ServerConfig` 增量添加可选 `Shadow ShadowReader` 并在 `apiMux` 挂载 `RegisterShadowRoutes` |
| Create | `internal/server/shadow_handlers_test.go` | Go | 基于 `httptest.ResponseRecorder` 的权限裁剪/零泄露与 5 探针对抗矩阵 `TestShadowDualRun_Adversarial` |
| Create | `web/src/components/ShadowPanel.vue` | Web | 遵循 `DESIGN.md` 的影子一致率、延迟/成本对比与分歧明细轻量组件 |
| Modify | `web/src/views/TopologyView.vue` | Web | 在右侧固定检视窗条件挂载 `ShadowPanel.vue`（选中 `judge` 或存在影子对账时展示） |
| Create | `web/src/__tests__/shadow_panel.spec.ts` | Web | Vitest 组件单测（一致率/延迟成本差/分歧表渲染、空态与 `404` 降级） |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/shadow/recorder.go`

- 冻结常量与模型：
  - `MaxDiffHistory = 100`（每个 `(unitID, shadowJudge)` 仅保留最新 100 条分歧/对比记录，防存储无限增长）；
  - `ShadowSummary` 持久化精确整数累计和 `TotalPrimaryLatencyMS int64` 与 `TotalShadowLatencyMS int64`（查询时按 `Total*LatencyMS / TotalCompared` 与 `AgreedCount / TotalCompared` 确定性推导平均值与一致率，零跨重启浮点漂移！）；
  - `CompareOutcomes(primary, shadow protocol.JudgeResultEnvelope) (agreed bool, primarySummary, shadowSummary string)`：
    - 若任一方非 `JudgeOutcomeAnswered` 或 `Answer == nil`：`agreed = (primary.Outcome == shadow.Outcome)`；
    - 双方均为 `JudgeOutcomeAnswered` 且 `Answer != nil`：
      - `ClassAnswer`：`agreed = (p.TopLabel == s.TopLabel)`；
      - `ProbAnswer`（单值 vs 单值）：`agreed = (band(p) == band(s))`（`< 0.35`=`no`、`> 0.65`=`yes`、其余 `uncertain`）；多 `Probs` vs 多 `Probs`：所有共有键均同区间且键集一致；单值 vs 多值 → `false`；
      - `ScoreAnswer`：`p.Kind == s.Kind && math.Abs(p.Value - s.Value) <= 0.5`；
      - 跨族不同类型：`agreed = false`；
  - `Recorder.RecordComparison(ctx, rec ShadowDiffRecord) error`：先检查 `ctx.Err()`，使用**每键容量 1 的 channel 信号量**（短锁取/放 channel，通过 `select { case sem <- struct{}{}: defer func() { <-sem }(); case <-ctx.Done(): return ctx.Err() }` 串行化，**绝不在任何 `sync.Mutex` 内持锁调用 `ctx`/Store**！）读改写 `StateManager("judge_shadow", encodeShadowKey(unitID, shadowJudge))`，更新 `ShadowSummary` 并追加至有界 `Diffs`（超 `MaxDiffHistory` 淘汰最旧条目），调用 `sm.Set` + `sm.Save(ctx)`；
  - `Recorder.ListSummaries(ctx, unitIDs []string)` 与 `Recorder.ListDiffs(ctx, unitID, shadowJudge string, limit int)`：经 `Store.ListActors(ctx, "judge_shadow")` + `decodeShadowKey` 精准过滤传入的已鉴权 `unitIDs`。

### 3.2 `internal/runtime/engine/judge_wire.go` 配对钩子

- 维护有界内存配对表 `shadowPending`（按 5 元组 **`(unitID, primaryJudgeAddr, shadowJudgeAddr, resourceKey, eventID)`** 建键，上限 `1024` 条 FIFO 淘汰防内存泄漏；锁内零 `ctx` 调用！）：
  - 主 `judge` 完成时，扇出遍历单元 `plan` 中所有 `ShadowOf == primary.Address` 的影子 `judge`，分别配对各自 5 元组槽位；
  - `node.Shadow == true` 的影子 `judge` 完成时：**绝对不触发下游 `IngestEvent` / `gate` / `reflex`**；仅与其自身 `(unitID, node.ShadowOf, node.Address, resourceKey, eventID)` 槽位配对，主/影双方均到达且均非 `JudgeOutcomeStale` 时，在锁外调用 `ShadowRecorder.RecordComparison` 落盘！

### 3.3 `internal/server/shadow_handlers.go` 与 `server.go`（零泄露 REST）

- 复用 `040` `resolveDirAccess`、`WriteJSON`、`WriteError`、`WriteNotFound`；`ShadowReader == nil` 时两路由均返回 `503 Service Unavailable`；
- `GET /api/v1/shadow/summary`（可选 query `dir` 默认 `"/"`、`unit_id`）：
  - 显式 `dir != "/"` 且 `!exists || !CanRead` → 通用 `404`；显式 `unit_id` 不存在或 `!CanRead` → 通用 `404`；
  - 按 `dir` 精确路径边界子树筛选且逐单元校验 `resolveDirAccess(ctx, st, p, u.DirPath, u.Visibility)`，仅汇总当前主体 `CanRead == true` 的单元列表调用 `ShadowReader.ListSummaries(ctx, readableUnitIDs)` 返回非 `nil` 数组；
- `GET /api/v1/shadow/diffs`（必填 query `unit_id`，可选 `shadow_judge`、`limit` 默认 `50`，`limit <= 0 || limit > 100` 或非整数返回 `400 invalid_argument`）：
  - 缺少 `unit_id` → `400`；`unit_id` 不存在或 `!CanRead` → 通用 `404`；返回非 `nil` 对比明细数组。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/runtime/shadow/recorder_test.go`（Probe 1 & 2）**：
   - **Probe 1（编译期零副作用硬门禁：直接/经 `locals` 间接/链式影子全拦截）**：验证 `shadow_of` 缺少 `shadow = true`、`shadow = true` 缺少 `shadow_of`、自引或链式指向另一 `shadow = true` 块、任何 `gate`/`reflex`/`retire` 直接引用或**经 `locals` 间接引用** `shadow` `judge` 均在 `lang.ValidateModule` 报错拦截；无 `shadow` 既有夹具 `.nervplan` SHA-256 100% 不变；
   - **Probe 2（三族一致率、整数延迟和无漂移、100 条有界淘汰与 SQLite 冷重启恢复）**：覆盖 `Choice`/`Prob`（含单 vs 多不匹配）/`Score`（含 `ordinal` vs `scalar` 不匹配）/非 `Answered` 一致性判定；写入 `125` 条对比记录断言 `TotalCompared == 125`、`len(Diffs) == 100` 且最旧 25 条被淘汰；SQLite 冷重启后完整恢复 `ShadowSummary` 与 `Diffs`。
2. **`internal/server/shadow_handlers_test.go`（含 `TestShadowDualRun_Adversarial`，Probe 3–5）**：
   - **Probe 3（运行期多影子双跑零副作用隔离）**：在真实 `Engine` + `MemStore` 中同时配置 1 个主 `judge` 与 **2 个 `shadow = true` 影子 `judge`**（影子故意返回相反高置信度结果），断言 2 条影子记录均独立写入 `Recorder`（零键碰撞！）、且下游 `reflex` 仅按主 `judge` 执行 **1 次（影子零副作用！）**；
   - **Probe 4（权限裁剪、`503` 空实现与零存在性泄露 `404`）**：`private` 目录下的影子统计对未授权 `user` 从 `GET /api/v1/shadow/summary` 中完全剔除，直访 `GET /api/v1/shadow/diffs?unit_id=sec-unit` 与不存在单元返回 **字节级一致的 `404`**；`limit=101` 返回 `400`；`ShadowReader == nil` 返回 `503`；
   - **Probe 5（`ShadowPanel.vue` Vitest 面板测试、零禁导与全局门禁收口）**：运行 `web/src/__tests__/shadow_panel.spec.ts` 验证 `ShadowPanel.vue` 渲染与 `TopologyView.vue` 挂载构建（`npm --prefix web run test` + `build`）；断言 `internal/runtime/shadow`、`internal/runtime/engine` 与 `internal/server` **非测试源码**零导入 SQLite/`nib`；执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
