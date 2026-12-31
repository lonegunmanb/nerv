# 分片 057：`providers/erya` 与 `providers/r42` 纯网络 HTTP API 插件

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.4 & §6.2、[../stage4/029-pkg-plugin-sdk.md](../stage4/029-pkg-plugin-sdk.md)、[../stage4/031-provider-sofa-runs.md](../stage4/031-provider-sofa-runs.md) 以及 [../stage7/049-provider-typesafe-api-judge.md](../stage7/049-provider-typesafe-api-judge.md)。
> **前置依赖**：Stage 4（`029` `pkg/plugin`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 纯网络 HTTP API、零 `nib`、零 SQLite、零真实公网测试** 的方式交付与兄弟系统 **`erya`（世界模型）** 和 **`r42`（深度研究平台）** 联动的两个标准 `plugin.Provider` 插件：

1. **`providers/erya`（世界模型持续更图与关联唤醒）**：
   - 完整实现 `029` `plugin.Provider`（`Name() == "erya"`）：
     - **`erya_context_linked`（`KindSignal`，`ExecutionPureNetworkIO`）**：轮询 `GET <base_url>/api/v1/events/context-links?cursor=<cursor>`（带游标续传与 `1 MiB` 响应限流），将 `erya` 新发现的实体/事件关联转为 `protocol.EventEnvelope`（用于唤醒 `055`/`056` 中的 `DORMANT` 休眠神经！）；
     - **`erya_record_observation`（`KindReflex`，`ExecutionPureNetworkIO`，`IdempotencyIdempotent`）**：调用 `POST <base_url>/api/v1/observations`（带 `Idempotency-Key: <OperationID>`，支持 `positive` / `negative` / `retraction` 辟谣极性），实现感知永不静音持续写入 `erya`，并支持只读 `Reconcile` 查 `GET <base_url>/api/v1/observations/by-op/<operationID>`。
2. **`providers/r42`（防刷屏唤醒深度研究）**：
   - 完整实现 `029` `plugin.Provider`（`Name() == "r42"`，`NewPoller` 返回明确不支持错误）：
     - **`r42_new_research`（`KindReflex`，`ExecutionPureNetworkIO`，`IdempotencyReconcilable`）**：调用 `POST <base_url>/api/v1/researches`（带 `Idempotency-Key: <OperationID>`、`topic_key`、`workflow_plan`、`brief` 与 `evidence_lineage`）；遇 `409` 返回 `ActionStatusConflict`，遇 `429`/5xx/EOF 返回 `ActionStatusUnknown` 并通过只读 `Reconcile`（`GET /api/v1/researches/by-op/<operationID>`）精确对账防止重复起研！

- **绝对禁止事项**：
  - **严禁**在 `providers/erya` 或 `providers/r42` 中导入 `nib`、SQLite、`os/exec` 或发起真实公网请求；
  - **严禁**允许非回环明文 `http://`（仅 `localhost` / `netip.ParseAddr(host).IsLoopback()` 放行 `http://`）、URL 内嵌 `u.User != nil`、或将 Bearer Token 明文写入错误字符串；
  - **严禁**在 `NewActionHandler`/`NewPoller` 构造期硬编码固定密钥（必须校验 `plugin.ParseSecretRef` 并在每次请求执行期调用 `deps.Secrets.Resolve(ctx, ...)`）。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `providers/erya/provider.go` | `erya` | `Config`、`NewProvider`/`Provider`（注册 `erya_context_linked`/`erya_record_observation` Schema、URL 规范化与工厂方法） |
| Create | `providers/erya/client.go` | `erya` | `erya_context_linked` 游标轮询器与 `erya_record_observation` 幂等 `ActionHandler`（含只读 `Reconcile`） |
| Create | `providers/erya/erya_test.go` | `erya_test` | 基于 `httptest.NewServer` 的游标续传、正面/辟谣写入、幂等对账与安全传输单测 |
| Create | `providers/r42/provider.go` | `r42` | `Config`、`NewProvider`/`Provider`（注册 `r42_new_research` Schema、URL 规范化与 `NewActionHandler`） |
| Create | `providers/r42/client.go` | `r42` | `r42_new_research` 可对账 `ActionHandler`（`Execute` + `409` 冲突 + 只读 `Reconcile` 精确状态映射） |
| Create | `providers/r42/r42_test.go` | `r42_test` | 基于 `httptest.NewServer` 的提交/冲突/断连只读对账、令牌脱敏与 5 探针对抗矩阵 `TestEryaAndR42Providers_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 共用 URL 与密钥安全规范（`erya` & `r42` 对齐 `049`）

- 两个 Provider 的 `Config` 均包含 `BaseURL string`、`TokenRef string`（可选）；
- `BaseURL` 去首尾空白经 `url.Parse` 校验：`Scheme ∈ {"http", "https"}`、非空 `u.Hostname()`、`u.User == nil`、`u.RawQuery == ""`、`u.Fragment == ""`；非回环主机强制 `https`；`strings.TrimRight(baseURL, "/")` 消除双斜杠；
- `TokenRef != ""` 时校验 `plugin.ParseSecretRef` 且 `deps.Secrets != nil`，每次请求期调用 `deps.Secrets.Resolve(ctx, ref)` 注入 `Authorization: Bearer <token>`；`deps.HTTPClient == nil` 回退带超时默认客户端，`deps.Now == nil` 回退 `time.Now`；响应体严格 `io.LimitReader(resp.Body, 1<<20)`；任何错误文案与 `ActionReceipt.ErrorMessage` 绝不回显 token 明文；
- **零 `nib` 本地安全门禁与回执契约（对齐 `031`）**：`NewPoller` 与两个 `Execute` 入口均前置校验 `spi.RequireLocalSafe(...)`（遇 `ExecutionComplexOffload` 零 HTTP 请求返回 `spi.ErrNibRequired`）；每条 `ActionReceipt` 必须填齐 `OperationID` 与 `ObservedAt`；`429`/5xx/网络错统一返回 `(ActionReceipt{Status: ActionStatusUnknown, ...}, err)`。

### 3.2 `providers/erya` 契约

- 编译期断言：`var _ plugin.Provider = (*Provider)(nil)`；
- `Schemas() []plugin.BlockSchema`（全部 `Provider: "erya"`, `Execution: plugin.ExecutionPureNetworkIO`, `token_ref` 标 `SecretRef: true`）：
  - `erya_context_linked`（`KindSignal`）：属性 `base_url`、`token_ref`；输出 `event_id`、`entity_key`、`relation`、`occurred_at`；
  - `erya_record_observation`（`KindReflex`，`Idempotency: plugin.IdempotencyIdempotent`）：属性 `base_url`、`token_ref`、`story_key`、`evidence_key`、`polarity`、`summary`、`source_url`、`topic`、`is_retracted`、`artifact_ref`；输出 `observation_id`；
- **`erya_context_linked` 轮询器（严格实现 `029` `plugin.PollFunc = func(ctx, cursor) (plugin.PollResult, error)`，绝不直接调用 `sink`！）**：
  - 请求 `GET <base_url>/api/v1/events/context-links`（带 `cursor` query），解码 `{ "events": [{ "event_id", "entity_key", "relation", "occurred_at", "payload" }], "next_cursor": "..." }`；
  - 逐条构造 `protocol.EventEnvelope{EventID, RootEventIDs: []string{eventID}, SignalType: "erya_context_linked", SignalName: signalName, ResourceKey: entityKey, OccurredAt: parsedOccurredAt, ObservedAt: now, Payload: payload}`（`signalName := spec.ID`，空白时回退 `"erya_context_linked"`；确保 `Payload` 为非空合法 JSON 且 `<= 4096B`）；
  - 返回 `plugin.PollResult{Events: events, NextCursor: nextCursor}`（若响应 `next_cursor == ""` 保留入参 `cursor` 不清空！）；遇 `429` 返回 `plugin.PollResult{RetryAfter: retryAfter}, err` 且不推进游标；遇 `5xx`/网络错返回 `plugin.PollResult{}, err` 不推进游标；
- `erya_record_observation` 执行器：校验 `polarity ∈ {"positive", "negative", "retraction"}`（非法返回 `ActionStatusFailed`）；调用 `POST <base_url>/api/v1/observations`（`Idempotency-Key: req.Causal.OperationID`）：
  - `200`/`201` → `(ActionReceipt{Status: ActionStatusSucceeded, RemoteRef: resp.ObservationID, ...}, nil)`；
  - `429`/5xx/网络错 → `(ActionReceipt{Status: ActionStatusUnknown, ...}, err)`；`400`/`401`/`403` → `(ActionReceipt{Status: ActionStatusFailed, ...}, nil)`；
  - `Reconcile(ctx, operationID, remoteRef)`：只读 `GET <base_url>/api/v1/observations/by-op/<url.PathEscape(operationID)>`（空白 ID 零请求返回 `ActionStatusUnknown`）：`200` → `ActionStatusSucceeded`、`404` → `ActionStatusFailed`（确认未落库）、其余错误 → `ActionStatusUnknown`。

### 3.3 `providers/r42` 契约

- 编译期断言：`var _ plugin.Provider = (*Provider)(nil)`；`NewPoller` 返回明确不支持错误；
- `Schemas() []plugin.BlockSchema`：
  - `r42_new_research`（`KindReflex`，`Provider: "r42"`，`Execution: plugin.ExecutionPureNetworkIO`，`Idempotency: plugin.IdempotencyReconcilable`）：属性 `base_url`、`token_ref`（`SecretRef: true`）、`topic_key`、`workflow_plan`、`brief`、`inputs`、`evidence_lineage`；输出 `research_id`；
- `r42_new_research` 执行器：调用 `POST <base_url>/api/v1/researches`（`Idempotency-Key: req.Causal.OperationID`），透传 `topic_key`/`workflow_plan`/`brief`/`inputs`/`evidence_lineage`：
  - `200`/`201` → `(ActionReceipt{Status: ActionStatusSucceeded, RemoteRef: resp.ResearchID, ...}, nil)`；
  - `409`/`412` → `(ActionReceipt{Status: ActionStatusConflict, ...}, nil)`；
  - `429`/5xx/网络错 → `(ActionReceipt{Status: ActionStatusUnknown, ...}, err)`；`400`/`401`/`403` → `(ActionReceipt{Status: ActionStatusFailed, ...}, nil)`；
  - `Reconcile(ctx, operationID, remoteRef)`：若两者皆空白零 HTTP 请求返回 `ActionStatusUnknown`；否则优先查 `GET <base_url>/api/v1/researches/<url.PathEscape(remoteRef)>`（当 `remoteRef != ""`），或 `GET <base_url>/api/v1/researches/by-op/<url.PathEscape(operationID)>`：
    - `200` 且 `status ∈ {"queued", "running", "succeeded", "completed"}` → `ActionStatusSucceeded`；
    - `200` 且 `status == "pending"` → `ActionStatusPending`；
    - `200` 且 **`status ∈ {"failed", "canceled", "cancelled"}`** 或 `404` → `ActionStatusFailed`（确认未成功/已中止，供 `ReflexActor` 安全决策！）；
    - `200` 未知 `status`、`401`/`403`/`429`、`5xx` 或网络错 → Fail-Closed `ActionStatusUnknown`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，全部基于 `httptest.NewServer`）

1. **`providers/erya/erya_test.go`（Probe 1 & 2）**：
   - **Probe 1（`erya_context_linked` `PollResult` 游标续传/429 退避与 `erya_record_observation` 正面/辟谣写入）**：假服务分两页返回关联事件，验证 `PollFunc` 返回准确 `PollResult.{Events, NextCursor}`、空 `next_cursor` 保留原游标、`429` 返回 `RetryAfter` 不推进游标、空 `spec.ID` 回退 `SignalName == "erya_context_linked"`；验证 `polarity = "positive"` 与 `"retraction"` 均携带 `Idempotency-Key` 写入成功并经 `Reconcile` 查回；非法 `polarity` 返回 `ActionStatusFailed`、`ExecutionComplexOffload` 返回 `spi.ErrNibRequired`；
   - **Probe 2（安全传输、尾斜杠规范化与零令牌泄漏）**：非回环 `http://` 与内嵌凭据被拒绝；带尾斜杠 `http://127.0.0.1:<port>/` 正确拼出单斜杠路径；500 报错 `ErrorMessage` 绝不包含解析后的 Bearer Token。
2. **`providers/r42/r42_test.go`（含 `TestEryaAndR42Providers_Adversarial`，Probe 3–5）**：
   - **Probe 3（`r42_new_research` 提交、`409` 冲突与断连只读 `Reconcile` 全状态闭环）**：验证 `201` 返回 `Succeeded` + `RemoteRef`、`409` 返回 `ActionStatusConflict`、`ExecutionComplexOffload` 返回 `spi.ErrNibRequired`、`503`/EOF 返回 `(ActionStatusUnknown, err)` 后经 `Reconcile` 精准映射 `running -> Succeeded`、`pending -> Pending`、`failed`/`canceled`/`404 -> Failed`、未知状态/`401`/`403`/双空 ID → `ActionStatusUnknown`；
   - **Probe 4（`plugin.Registry` 零冲突注册与不支持入口校验）**：同时向 `plugin.NewRegistry()` 注册 `erya.NewProvider()` 与 `r42.NewProvider()` 并 `RegisterSchemas(schemaReg)` 零冲突；验证 `r42.NewPoller` 返回不支持错误；
   - **Probe 5（零 `nib`/SQLite/`os/exec` 与全局门禁收口）**：断言两包零禁导；执行 `go run ./scripts/check-go-quality.go --full`，确认四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
