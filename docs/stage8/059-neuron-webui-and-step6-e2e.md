# 分片 059：`Neuron`/盲区 REST、WebUI 电位面板、`cmd/nerv` 装配与 Step 6 里程碑 E2E

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.4 & §6.2、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §3（`neuron` 四向汇聚箭头）以及 [055](./055-observation-lifecycle-and-blindspot-reservoir.md)–[058](./058-engine-neuron-thalamus-wiring.md)。
> **前置依赖**：Stage 7（`052`）、Stage 8（`055`–`058`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片完成 Stage 8 的控制面 REST、WebUI 脉冲电位/盲区视图与 `cmd/nerv` 最终装配，并以真实 SQLite + `httptest.NewServer` 假 `erya` + 假 `r42` 跑通七步路线图 **Step 6 里程碑端到端闭环验收（仍 100% 零 `nib`、数据库无关、四大 TLA+ 证明 0s 跳过）**：

1. **权限裁剪 `Neuron`/生命周期/盲区 REST API（`internal/server/{neuron_handlers.go,server.go}`）**：
   - 定义窄接口 `NeuronObserver`（`ListNeuronSnapshots`、`SleepUnit`、`WakeUnit`、`ResolveUnit`）与 `BlindspotReader`（`ListSamples`），空实现一律返回 `503 Service Unavailable`；
   - `GET /api/v1/units/{id}/neurons` 与 `POST /api/v1/units/{id}/lifecycle` 严格传入 `unit.Visibility` 执行 `resolveDirAccess(ctx, st, p, unit.DirPath, unit.Visibility)`（无权读通用 `404` 零泄露；`lifecycle` 要求 `CanOperate` + 二次确认 `confirm_unit_id` + 审计理由 `>= 4` 字；终态 `ARCHIVED`/`RESOLVED` 映射 `409`）；
   - `GET /api/v1/blindspot/samples` 读取 `"global"` 蓄水池，严格要求根 `"/"` `resolveDirAccess` `CanGovern == true`（`Viewer`/`Operator`/`Agent` 均返回 `403` 防止跨目录窥探全局野生信号！）。
2. **轻量 WebUI 脉冲电位与盲区巡检组件（`web/`）**：
   - `NeuronBlindspotPanel.vue` 严格遵循已批准的 `DESIGN.md`（深海夜航蓝、`0px` 零圆角、`tabular-nums`、`neuron` 四向汇聚箭头与琥珀 `cooldown` 虚框），展示实时电位（`0.72 / 1.00`）、正/负 Top-K 证据血缘、带二次确认的休眠/唤醒/完结按钮与盲区样本列表；挂载于 `TopologyView.vue` 右侧固定检视窗并配独立 Vitest 单测。
3. **`cmd/nerv` 装配与 Step 6 全链路 E2E（`internal/cli/{root.go,server.go,step6_e2e_test.go}`）**：
   - `DefaultProviderRegistry()` 注册 `erya.NewProvider()` 与 `r42.NewProvider()`；
   - `nerv server` 以 `thalamus.NewVirtualSensorCoalescer` 包裹 `LocalCollectorHost`，装配 `HybridRouter`、`Blindspot` 蓄水池与 `ServerConfig.{Neurons, Blindspot}`，跑通突发新闻→`erya` 持续更图（含辟谣）+ `neuron` 冷却唤醒 `r42` + `Dormant` 被动唤醒 + 虚拟感官合并 + SQLite 冷重启全链路验收！

- **绝对禁止事项**：
  - **严禁**在 `cmd/` 下新增除 `cmd/nerv` 外的第二个二进制或引入任何 `nib` 依赖；
  - **严禁**在 `neuron_handlers_test.go` 启动真实 TCP `httptest.NewServer`（统一使用 `httptest.ResponseRecorder`）；
  - **严禁**修改 `contracts/actors/` 或发起真实公网请求。

---

## 2. 精确文件清单（共 9 个文件，禁止增删改名）

| 操作 | 相对路径 | 所属端 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `internal/server/neuron_handlers.go` | Go | `NeuronObserver`/`BlindspotReader` 窄接口与 `/units/{id}/neurons`、`/units/{id}/lifecycle`、`/blindspot/samples` 处理器 |
| Modify | `internal/server/server.go` | Go | `ServerConfig` 增量可选 `Neurons`/`Blindspot` 并在 `apiMux` 挂载 `RegisterNeuronRoutes` |
| Create | `internal/server/neuron_handlers_test.go` | Go | 基于 `ResponseRecorder` 的 `/neurons` `404` 零泄露、`/lifecycle` 二次确认与 `/blindspot/samples` `403` 单测 |
| Modify | `internal/cli/root.go` | Go | `DefaultProviderRegistry()` 注册 `erya.NewProvider()` 与 `r42.NewProvider()` |
| Modify | `internal/cli/server.go` | Go | 用 `thalamus.VirtualSensorCoalescer` 包裹 `LocalCollectorHost`，装配 `HybridRouter`/`Reservoir`/`Neurons`/`Blindspot` |
| Create | `internal/cli/step6_e2e_test.go` | Go | Step 6 里程碑全链路 E2E（假 `erya` + 假 `r42` + 虚拟感官合并 + SQLite 冷重启）与 5 探针对抗矩阵 `TestStep6CLI_Adversarial` |
| Create | `web/src/components/NeuronBlindspotPanel.vue` | Web | 遵循 `DESIGN.md` 的 `neuron` 电位进度（`0.72 / 1.00`）、正负血缘、生命周期控制与盲区抽检组件 |
| Modify | `web/src/views/TopologyView.vue` | Web | 在右侧固定检视窗条件挂载 `NeuronBlindspotPanel.vue` |
| Create | `web/src/__tests__/neuron_blindspot.spec.ts` | Web | Vitest 组件单测（电位渲染、辟谣负血缘、生命周期二次确认与盲区 `403` 降级） |

---

## 3. 保姆级实现细则

### 3.1 `internal/server/neuron_handlers.go`（零泄露与权限门禁）

- 窄接口（含编译期契约断言 `var _ NeuronObserver = (*engine.Engine)(nil)` 与 `var _ BlindspotReader = (*blindspot.Reservoir)(nil)`）：
  ```go
  type NeuronObserver interface {
      ListNeuronSnapshots(ctx context.Context, unitID string) ([]engine.NeuronSnapshot, error)
      SleepUnit(ctx context.Context, unitID, reason string) error
      WakeUnit(ctx context.Context, unitID, reason string) error
      ResolveUnit(ctx context.Context, unitID, reason string) error
  }
  type BlindspotReader interface {
      ListSamples(ctx context.Context, scopeKey string, limit int) (samples []blindspot.BlindspotSample, seenCount int64, droppedQuotaCount int64, err error)
  }
  ```
- **前置 `503` 空实现守卫（对齐 `ObserveHandler.handleRevoke`）**：三个端点均在解码请求体/解析 query/查 `Store` 之前，优先检查依赖注入非空：
- `GET /api/v1/units/{id}/neurons`：前置 `Store == nil || Neurons == nil` → `503`；查 `UnitRecord` + `resolveDirAccess(ctx, st, p, rec.DirPath, rec.Visibility)`（`!exists || !CanRead` → 通用 `404`），返回非 `nil` `[]NeuronSnapshot`；
- `POST /api/v1/units/{id}/lifecycle`：前置 `Store == nil || Neurons == nil` → `503`；再 `MaxBytesReader(64<<10)` 解码 `{ "action": "sleep"|"wake"|"resolve", "confirm_unit_id", "reason" }`，校验 `action`、`confirm_unit_id == id`、`len(strings.TrimSpace(reason)) >= 4`（`400`），再经 `resolveDirAccess(ctx, st, p, rec.DirPath, rec.Visibility)` 评估（`!exists || !CanRead` → `404`、`!CanOperate` → `403`）；错误映射 `errors.Is(err, engine.ErrUnitNotFound)` → `404`、`errors.Is(err, engine.ErrUnitArchived)` → `409 Conflict`；
- `GET /api/v1/blindspot/samples`（可选 query `limit` 默认 `50`，`<= 0 || > 256` 返回 `400`）：前置 `Store == nil || Blindspot == nil` → `503`；调用 `resolveDirAccess(ctx, st, p, "/", "")`，仅当 `exists && dec.CanGovern` 放行读取 `"global"` 蓄水池（否则 `403 forbidden`），冻结 JSON 响应结构 `{ "samples": [...], "seen_count": <int64>, "dropped_quota_count": <int64> }`（`samples` 恒为非 `nil` 数组 `[]`）。

### 3.2 `internal/cli/root.go` 与 `internal/cli/server.go`

- `DefaultProviderRegistry()` 注册 `github`、`sofa`、`typesafe`、`erya`、`r42` 共 5 个纯网络 API Provider；
- `nerv server` 构造 `coalescer := thalamus.NewVirtualSensorCoalescer(localCollectors)` 注入 `EngineConfig.Collectors`，构造 `router := thalamus.NewHybridRouter()` 与 `reservoir, err := blindspot.NewReservoir(st, ...)` 注入 `EngineConfig.{Router, Blindspot}`，将 `Neurons: eng`、`Blindspot: reservoir` 注入 `server.ServerConfig`，并在优雅停机路径调用 `coalescer.Close(shutdownCtx)` 统一回收共享采集流。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

1. **`internal/server/neuron_handlers_test.go`（Probe 1）**：
   - `ResponseRecorder` 验证未授权用户直访 `GET /api/v1/units/sec-unit/neurons` 与 `POST /api/v1/units/sec-unit/lifecycle`（含单单元覆写 `private`！）与不存在单元返回字节级一致 `404`；
   - `POST /api/v1/units/{id}/lifecycle` 验证非法 `action`、`confirm_unit_id != id`、`len(strings.TrimSpace(reason)) < 4` 返回 `400`；`Viewer`/`Agent` 返回 `403`；`Operator` 二次确认 `sleep`/`wake`/`resolve` 返回 `200`，对终态 `RESOLVED` 调 `wake` 返回 `409`，`engine.ErrUnitNotFound` 返回 `404`；
   - `GET /api/v1/blindspot/samples` 验证 `Viewer`/`Operator`/`Agent` 均返回 `403`，仅根 `"/"` `Owner` 返回 `200` 且 JSON 含 `samples`/`seen_count`/`dropped_quota_count`；
   - 三端点验证 `Store == nil` 或 `Neurons == nil`/`Blindspot == nil` 前置返回 `503`。
2. **`internal/cli/step6_e2e_test.go`（含 `TestStep6CLI_Adversarial`，Probe 2–5）**：
   - **Probe 2（7×24 突发新闻 → `erya` 持续更图含辟谣 + `neuron` 冷却节流唤醒 `r42` 深研）**：
     - 启动 `httptest.NewServer` 假 `erya` 与假 `r42` + `nerv server --dev --listen 127.0.0.1:0`（SQLite）；
     - 连续投递多条同叙事快讯（含后续官方辟谣负证据）：断言 `erya_record_observation` 收到全部正/负观察写入（**感知永不静音！**）、`neuron` 跨阈值后唤醒 `r42_new_research` **恰好 1 次**、冷却期内转载快讯被节流（`r42` 仍为 **1 次**）而 `erya` 持续记录；
   - **Probe 3（`Dormant` 休眠释放 + `erya_context_linked` 被动唤醒 + 盲区蓄水池）**：
     - 调用 `POST /api/v1/units/{id}/lifecycle` 置单元为 `sleep` → 验证轮询停止、`timeout` 冻结 → 假 `erya` 推送 `erya_context_linked` 命中唤醒锚点 → 验证单元自动恢复 `ACTIVE`；
     - 投递未匹配野生信号 → 验证 `Owner` 经 `GET /api/v1/blindspot/samples` 查得脱敏样本；
   - **Probe 4（2 单元虚拟感官合并 + SQLite 冷重启零重复起研）**：
     - 同时部署 2 个订阅完全相同 `erya_context_linked` 配置的活跃单元 → 断言经 `thalamus.VirtualSensorCoalescer` 合并后假上游仅收到 **1 条物理轮询流**；
     - SQLite 停机冷重启后，验证 `NeuronActor` 证据血缘/`cooldown` 与盲区蓄水池完整恢复，再投递冷却期内快讯断言 `r42` 调用数仍为 `1`（零重复起研！）；
   - **Probe 5（WebUI Vitest + 单二进制红线 + Stage 8 全量门禁收口）**：
     - 执行 `npm --prefix web run test`（含 `neuron_blindspot.spec.ts`）与 `npm --prefix web run build`；
     - 验证 `cmd/` 仍仅有 `cmd/nerv` 唯一入口；执行 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、零 `nib`、**四大 TLA+ 模型（`Gate`/`Timeout`/`Reflex`/`Neuron`）均 0s 缓存跳过** 与全部单测 `< 30s` 全绿通过（**Step 6 里程碑圆满达成！**）。
