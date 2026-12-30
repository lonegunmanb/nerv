# 分片 031：`providers/sofa`（`sofa_new_run` 幂等创建、`sofa_run_event` 轮询与只读对账）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.4 & §5.2 & §5.6 & §6.2、[026-local-collector-host-and-action-runner.md](./026-local-collector-host-and-action-runner.md) 以及 [029-pkg-plugin-sdk.md](./029-pkg-plugin-sdk.md)。
> **前置依赖**：Stage 1（`002` `protocol`/`spi`）、Stage 2（`010` `lang`）、Stage 4（`029` `pkg/plugin`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 纯 Go 标准库 `net/http`**（零 SQLite、零 `nib`）交付 `providers/sofa`，打通 `nerv` 对接 `sofa` 控制面（`POST /api/v1/runs` 与 `GET /api/v1/runs/{run_id}`）的全部纯网络能力：

1. **纯 `net/http` `sofa` REST 客户端（`client.go`）**：支持本地开发免密与生产 `token_ref`（构造期预校验 `plugin.ParseSecretRef` + `Secrets != nil`，错误零明文泄漏），严格校验 `ValidateRunID` 防路径穿越，支持 `429 Retry-After` 限流解析（`*RateLimitError`）与 `4 MiB` 响应体上限防 OOM。
2. **`sofa_run_event` 轮询器与 `sofa_new_run` 幂等动作（`run_collector.go`）**：
   - `sofa_run_event`（`signal`，`ExecutionPureNetworkIO`）：支持单 `run_id` 盯盘（v2.3 §5.6）与全局列表轮询；采用**严格幂等有界 FIFO 状态游标**（更新已有 `run_id` 绝不重复追加 `Order`），仅在 `(status, updated_at)` 跃迁时发射事件；单 `run_id` 遇 `404`（含首轮即不存在，防 v2.3 §5.6 永久空转）按常量签名 `deletedSig = "DELETED"` 仅发射一次 `"DELETED"` 事件；遇 `429` 透传 `PollResult.RetryAfter`；
   - `sofa_new_run`（`reflex`，`ExecutionPureNetworkIO`、`IdempotencyIdempotent`）：未指定 `run_id` 时由 `OperationID` 派生确定性 `DeriveRunID(opID)`；遇 `409 Conflict` 自动 `GetRun` 校验（`200` 幂等成功、`401`/`403` Fail-Closed `ActionStatusUnknown`）；`Reconcile` 按**严格四级优先级**（非空 `remoteRef` 畸形即 Fail-Closed 禁回退 → 同进程有界 `opRunID` → 静态块级 `cfg.RunID` → `DeriveRunID(opID)`）精准对账。
3. **Provider 注册与 Schema 声明（`provider.go`）**：实现 `plugin.Provider`（`Name() == "sofa"`），导出 `sofa_run_event` 与 `sofa_new_run` 强类型 `lang.BlockSchema`（补齐 `updated_at` 与 `run_id` `Outputs` 对齐 v2.3 §5.2）。

- **绝对禁止事项**：
  - **严禁**引入 SQLite 驱动、任何 `nib` 包或执行本地 `sofa` CLI 子进程（必须纯 `net/http` 调用 `sofa` HTTP API！）；
  - **严禁**在任何 `error` 文本或日志中拼接原始 `token` 明文，或发起真实网络请求（全部单测基于 `httptest.NewServer` + `deps.HTTPClient`）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `providers/sofa/client.go` | `sofa` | `ClientConfig`、`RateLimitError`、`ValidateRunID`、`DeriveRunID`、`RunInfo`、`CreateRunRequest`、`Client`（纯 `net/http` `CreateRun`/`GetRun`/`ListRuns`） |
| Create | `providers/sofa/run_collector.go` | `sofa` | `sofa_run_event` 幂等 FIFO 状态游标轮询器（含 `404 -> DELETED` 与 `429 Retry-After`）与 `sofa_new_run` 幂等动作处理器（四级 `Reconcile`） |
| Create | `providers/sofa/provider.go` | `sofa` | `Provider` 实现 `plugin.Provider`、`NewProvider()` 与 `Schemas()` |
| Create | `providers/sofa/sofa_test.go` | `sofa_test` | `httptest.NewServer` 模拟 `sofa` API：幂等 `409`、状态跃迁、`404 -> DELETED`、`429 Retry-After`、自定义 `run_id`/冷重启 `Reconcile` 与 5 探针对抗矩阵 `TestSofaProvider_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/sofa/client.go`（纯 `net/http` + 限流与安全校验）

- `const DefaultBaseURL = "http://127.0.0.1:8080"`、`const maxResponseBodyBytes = 4 << 20`（4 MiB）；
- `type RateLimitError struct { StatusCode int; RetryAfter time.Duration }`；
- `ValidateRunID(id string) error`：严格匹配 `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$` 且禁止含 `".."`；
- `DeriveRunID(operationID string) string`：计算 `"nerv-" + hex(sha256(operationID))[:16]`（确定性且恒满足 `ValidateRunID`）；
- `ClientConfig { BaseURL string; TokenRef string; Secrets plugin.SecretResolver; HTTPClient *http.Client }`：
  - `BaseURL` 为空回退 `DefaultBaseURL`，校验 `http`/`https` 并去尾部 `"/"`；`HTTPClient == nil` 回退 `&http.Client{Timeout: 10 * time.Second}`；
  - `TokenRef` 允许为空（本地无鉴权 `sofa server`）；**当 `strings.TrimSpace(TokenRef) != ""` 时构造期立即校验 `plugin.ParseSecretRef(TokenRef)` 与 `Secrets != nil`**，每次请求注入 `Authorization: Bearer <sv.Value()>`，返回错误绝不含明文；
  - 响应体经 `io.LimitReader(resp.Body, maxResponseBodyBytes+1)` 读取并在 `defer resp.Body.Close()` 关闭（超 4 MiB 报错）；
  - 遇 `429 Too Many Requests` 解析 `Retry-After`（秒数或 HTTP-date，下限 `1s`）返回 `*RateLimitError{StatusCode: 429, RetryAfter: d}`。
- 三个 REST 方法：`CreateRun(ctx, req)`（`POST /api/v1/runs`，`envs` 零 `nil` 序列化为 `{}`）、`GetRun(ctx, runID)`（先 `ValidateRunID`，`GET /api/v1/runs/{run_id}`）、`ListRuns(ctx)`（`GET /api/v1/runs`，按 `RunID` 字典序排序）。

### 3.2 `providers/sofa/run_collector.go`（幂等 FIFO 游标、`404 -> DELETED` 与四级 `Reconcile`）

- **幂等有界 FIFO 游标**：`type runCursor struct { Seen map[string]string \`json:"seen"\`; Order []string \`json:"order"\` }`（默认容量 `4096`）：
  - 反序列化游标 JSON 失败立即报错（绝不静默清空重放）；初始化 `nil` `Seen` 并按 `Seen` 去重规范化 `Order` 保持不变量 `len(Order) == len(Seen)`；
  - 更新已存在 `run_id` 的签名时**仅覆写 `cur.Seen[id]`，绝不向 `cur.Order` 追加重复项**；仅新 `run_id` 追加至 `Order` 并在超容时淘汰队头。
- **`sofa_run_event` 轮询器**（`deps.Now == nil` 回退 `time.Now`）：
  - 常量：`const deletedSig = "DELETED"`；
  - 从 `spec.ConfigJSON` 解析 `{ "base_url": "...", "token_ref": "...", "run_id": "" }`：
    - 若 `cfg.RunID != ""`：校验 `ValidateRunID`，调用 `client.GetRun(ctx, cfg.RunID)`；遇 `404` 时（**含首轮即不存在**，符合 v2.3 §5.6 盯盘已存在前序 Run、防止永久空转；若后续 Run 变为 `200`，其 `RUNNING|<ts>` 签名异于 `deletedSig` 仍正常跃迁）检查 `cur.Seen[cfg.RunID] != deletedSig`，仅首遇时发射 `EventID = fmt.Sprintf("sofa:run:%s:DELETED", cfg.RunID)`、`status = "DELETED"` 并记 `cur.Seen[cfg.RunID] = deletedSig`；
    - 若 `cfg.RunID == ""`：调用 `client.ListRuns(ctx)` 按 `RunID` 字典序遍历；
  - 仅当 `sig := r.Status + "|" + r.UpdatedAt.UTC().Format(time.RFC3339Nano)` 异于 `cur.Seen[r.RunID]` 时发射 `protocol.EventEnvelope`（`Payload` 含 `run_id`/`status`/`plan_file`/`pr_number`/`updated_at`）并更新 `NextCursor`；
  - 遇 `*RateLimitError` 返回 **`plugin.PollResult{RetryAfter: rl.RetryAfter}, rl`**（不推进游标）；其他 `5xx`/网络错误返回错误不推进游标。
- **`sofa_new_run` 动作处理器（`IdempotencyIdempotent`）**：
  - 块级配置 `cfgJSON`: `{ "base_url": "...", "token_ref": "...", "run_id": "" }`（静态 `cfg.RunID` 非空时校验 `ValidateRunID`）；内部持有受 `sync.Mutex` 保护的幂等有界 FIFO `opRunID`（容量 `4096`）；每条返回 `spi.ActionReceipt` 均填充 `OperationID` 与 `ObservedAt: now().UTC()`；
  - **`Execute(ctx, req)`**：
    1. 校验 `spi.RequireLocalSafe(req.Execution)`；解析 `PayloadJSON`（`plan_file` 必填，`run_id` 优先级：`PayloadJSON.run_id` → `cfg.RunID` → `DeriveRunID(req.Causal.OperationID)`，均须通过 `ValidateRunID`）；
    2. **发 HTTP 前先登记 `opRunID[req.Causal.OperationID] = runID`**；调用 `client.CreateRun`：
       - `200`/`201` → `ActionStatusSucceeded` + `RemoteRef = "sofa.sofa_new_run:" + runID`；
       - **`409 Conflict`**：调用 `client.GetRun(ctx, runID)`——`200` 幂等返回 `ActionStatusSucceeded` + `RemoteRef`；`404`/`409` 返回 `ActionStatusConflict`；`401`/`403`/其他 `4xx` Fail-Closed 返回 `ActionStatusUnknown`；`429`/`5xx`/网络错返回 `error`；
       - `400`/`401`/`403`/`404`/`422` → `ActionStatusFailed`；`429`/`5xx`/网络错 → 返回 `error`（`OutcomeLost`）。
  - **`Reconcile(ctx, operationID, remoteRef)`**（严格四级优先级，绝不误判自定义 `run_id`）：
    1. 若 `remoteRef != ""`：必须精确匹配 `"sofa.sofa_new_run:<runID>"` 且通过 `ValidateRunID`，**畸形立即 Fail-Closed 返回 `ActionStatusUnknown`（绝不回退 `DeriveRunID`！）**；
    2. 否则若同进程 `opRunID[operationID]` 命中：使用记录的 `runID`（覆盖动态 `PayloadJSON.run_id` 遇 `OutcomeLost`）；
    3. 否则若静态块级 `cfg.RunID != ""`：使用 `cfg.RunID`（覆盖冷重启静态配置）；
    4. 否则回退 `DeriveRunID(operationID)`（覆盖冷重启默认派生 `run_id`）；*(注：动态 per-request `PayloadJSON.run_id` 覆盖仅可通过 `remoteRef` 或同进程 `opRunID` 对账，冷重启零态对账应使用默认派生 `run_id` 或静态 `cfg.RunID`)*；
    5. 调用 `client.GetRun(ctx, runID)`：`200` → `ActionStatusSucceeded` + `RemoteRef`；`404` → `ActionStatusFailed`；`401`/`403` → `ActionStatusUnknown`；`429`/`5xx`/网络错 → 返回 `error`（`ReconcileStillPending`）。

### 3.3 `providers/sofa/provider.go`

- 编译期断言：`var _ plugin.Provider = (*Provider)(nil)`；`Name()` 返回 `"sofa"`；
- `Schemas()` 返回 2 个通过 `Validate()` 的 `lang.BlockSchema`（均显式设 `Provider: "sofa"`）：
  1. `KindSignal` / `TypeName: "sofa_run_event"` / `Execution: spi.ExecutionPureNetworkIO`（属性 `run_id`/`base_url` 可选、`token_ref` `SecretRef: true`；`Outputs` 声明 `run_id`/`status`/`plan_file`/`pr_number`/`updated_at`）；
  2. `KindReflex` / `TypeName: "sofa_new_run"` / `Execution: spi.ExecutionPureNetworkIO` / `Idempotency: spi.IdempotencyIdempotent`（属性 `plan_file` 必填、`envs`/`run_id`/`base_url` 可选、`token_ref` `SecretRef: true`；`Outputs` 声明 `run_id` 对齐 v2.3 §5.2）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`providers/sofa/sofa_test.go`（全部基于 `httptest.NewServer` + `deps.HTTPClient`，含 `TestSofaProvider_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（幂等 `409`、状态跃迁去重、`404 -> DELETED` 与 `429 Retry-After`）**：
   - `sofa_new_run` 首次 `201` 成功；二次重放遇 `409` → `GetRun` 返回 `200` 幂等成功、`GetRun` 返回 `403` 收敛 `ActionStatusUnknown`；
   - `sofa_run_event` 连续相同 `RUNNING` 仅发 1 次；跃迁 `SUCCEEDED` 发第 2 次；单 `run_id` 首轮 `404` 仅发 1 次常量签名 `"DELETED"`，二次 `404` 不刷屏；`429` + `Retry-After: 7` 返回 `PollResult.RetryAfter == 7s` 且不推进游标。
2. **Probe 2（路径穿越、OOM 与令牌零泄漏）**：
   - `ValidateRunID` 拦截 `"../admin"`、`"a/b"`、空串；超 `4 MiB` 响应体被拒绝；`401`/`500` 错误文本绝对不含令牌明文。
3. **Probe 3（四级 `Reconcile` 全分支：自定义 `run_id`、畸形 `remoteRef` 与冷重启）**：
   - 动态自定义 `run_id = "custom-1"` 遇 `502`（`OutcomeLost`）后同进程 `Reconcile(opID, "")` 命中 `opRunID` 查 `GET /api/v1/runs/custom-1` 成功收敛；
   - 非空畸形 `remoteRef`（`"sofa.sofa_new_run:../bad"` / `"wrong:1"`）立即返回 `ActionStatusUnknown` 且**零 HTTP 请求**；
   - 全新 handler（冷重启）验证静态 `cfg.RunID`、默认 `DeriveRunID(opID)` 与显式 `remoteRef` 的 `200`/`404`/`403`/`503` 全分支。
4. **Probe 4（Fail-Closed 与幂等 FIFO 游标淘汰）**：
   - `ExecutionComplexOffload` 返回 `spi.ErrNibRequired` 零 HTTP 请求；非法/缺 `Secrets` 的 `token_ref` 构造期报错；畸形游标 JSON 报错不静默清空；
   - 游标容量 `2` 时对 `run-1` 连续跃迁 `RUNNING -> SUCCEEDED` 再观察 `run-2` → 断言 `run-1` 与 `run-2` **均保留**，直到 `run-3` 到来才淘汰 `run-1`。
5. **Probe 5（`plugin.Registry` → `lang.SchemaRegistry` 编译 v2.3 §5.2/§5.6 真实规则 + 全局门禁收口）**：
   - 注册 `sofa.NewProvider()` 编译 v2.3 §5.2 & §5.6 通过；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib`/零子进程调用与全单测 `< 30s` 全绿通过。
