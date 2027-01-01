# 分片 065：`providers/nib` 双工自省信号、通用逃生舱与本地紧急告警通道

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.3 & §3.4、[064-adapters-nib-collector-action-blob.md](./064-adapters-nib-collector-action-blob.md) 以及既有 [../../pkg/plugin/conformance/suite.go](../../pkg/plugin/conformance/suite.go)、[../../.golangci.yml](../../.golangci.yml)。
> **前置依赖**：Stage 5（`036` `pkg/plugin/conformance`）、Stage 9（`064` `adapters/nib/`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 **`providers/nib/`（严格 0 行 `sofa/nib`、`nib` 或 `adapters/nib` Go 包导入，100% 纯 `net/http` + `encoding/json` 通过 `depguard.no_nib_in_core`）** 中交付官方 `nib` 双工插件，实现集群自省观测、故障防自激风暴免疫、独立于 `nib` 的本地紧急告警通道与 `nib_run_task` 通用容器逃生舱：

1. **上行集群自省信号源（`providers/nib/client.go` + `provider.go`）**：
   - `signal "nib_task_event"`（`ExecutionPureNetworkIO`）：增量轮询 `nib` 任务事件与 `ListDecisions` 周期对账，输出 `task_id`、`status`、`waiting_human_sec`、`diag_depth`、`diag_immune` 等字段；支持游标去重与退避重试；
   - `signal "nib_worker_event"`（`ExecutionPureNetworkIO`）：轮询 `nib` `ListWorkers` 产出节点掉线/恢复/队列积压变更事件；
   - **安全红线 1 — 递归深度免疫防风暴**：凡由自省诊断触发的 `nib` 任务均强制打标 `nerv_diag_depth = parent_depth + 1`；当 `nib_task_event` 检测到 `diag_depth >= max_diag_depth`（默认 `1`）时，在载荷中显式标记 `diag_immune = true` 且 `nib_run_task` 校验器拒绝 `diag_depth >= max_diag_depth`，彻底阻断“诊断任务失败 → 再次触发诊断”的级联风暴！
2. **安全红线 2 — 独立于 `nib` 的本地紧急告警通道（`providers/nib/emergency.go`）**：
   - `reflex "nib_emergency_alert"`（`ExecutionPureNetworkIO`、`IdempotencyIdempotent`）：**完全不依赖 `nib` 集群可用性**，直接由 `nerv` 本地纯 HTTP POST 向配置的紧急 Webhook（带 `X-Nerv-Operation-ID` 幂等头与 `SecretRef` 鉴权）发出最高优求救告警，确保 `nib` 全集群宕机时仍能可靠向外报警；
3. **下行通用任务逃生舱（`providers/nib/provider.go`）**：
   - `reflex "nib_run_task"`（`ExecutionComplexOffload`）：映射 `TaskSpec` 关键属性（`executor`、`priority`、`resources`、`inputs`、`secret_refs`、`payload`、`recovery_policy`、`parent_diag_depth`、`max_diag_depth`）；
   - **默认强制 `IdempotencyNonReplayable`（`recovery_policy = "manual"`）**，仅当用户在 HCL 中显式声明 `recovery_policy = "automatic"` 时方允许覆盖；其本地 `ActionHandler.Execute` 在首行检查 `ctx.Err()` 后**无条件 Fail-Closed 返回 `spi.ErrNibRequired`**（即使调用方误传 `ExecutionPureNetworkIO` 也绝不本地执行，必须经 `064` `NibActionRunner` 卸载！）。

- **绝对禁止事项**：
  - **严禁**在 `providers/nib/` 任何文件中导入 `github.com/lonegunmanb/sofa/nib`、`github.com/lonegunmanb/nib` 或 `adapters/nib`；
  - **严禁**把 `nib_run_task` 默认幂等档位设为 `idempotent` 或允许在本地执行脚本/容器；
  - **严禁**在单测中发起真实公网请求（100% 基于 `httptest.NewServer`）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `providers/nib/client.go` | `nibprovider` | 纯 HTTP `nib` REST 客户端（`ListTaskEvents`/`ListWorkers`/`ListDecisions`、脱敏错误与重试头解析） |
| Create | `providers/nib/emergency.go` | `nibprovider` | 独立于 `nib` 的 `nib_emergency_alert` 本地纯 HTTP 紧急告警动作与幂等头处理 |
| Create | `providers/nib/provider.go` | `nibprovider` | `Provider`、`Schemas()`（4 原语）、轮询工厂、`ValidateDiagDepth` 免疫守卫与 `nib_run_task` 本地 Fail-Closed 桩 |
| Create | `providers/nib/provider_test.go` | `nibprovider_test` | `httptest` 假 `nib`/Webhook 测试、`conformance.RunProviderConformance` 与 5 探针对抗矩阵 `TestNibProvider_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/nib/provider.go`（4 个 Schema、游标校验、`ctx.Err()` 前置与递归深度免疫）

- `Name() string` 返回 `"nib"`；`Schemas()` 返回 4 个强类型 `plugin.BlockSchema`：
  1. `signal "nib_task_event"`（`ExecutionPureNetworkIO`、`DeliveryEvent`）：属性 `base_url`（必填 `cty.String`）、`token_ref`（`SecretRef: true`）、`namespace`（可选）、`max_diag_depth`（可选 `cty.Number`，默认 `1`）；输出 `task_id`、`status`、`waiting_human_sec`、`diag_depth`、`diag_immune`（`cty.Bool`）；
  2. `signal "nib_worker_event"`（`ExecutionPureNetworkIO`、`DeliveryStateSnapshot`）：属性 `base_url`（必填）、`token_ref`（`SecretRef: true`）；输出 `worker_id`、`status`、`queue_depth`、`last_heartbeat_at`；
     - **畸形游标 Fail-Closed**：`nib_task_event` 与 `nib_worker_event` 两个轮询器对非空 `cursor` 均必须执行 JSON 解析校验，畸形游标直接返回错误（满足 `conformance.CheckMalformedInputsFailClosed`）；
  3. `reflex "nib_run_task"`（`ExecutionComplexOffload`、`IdempotencyNonReplayable`）：属性 `executor`（必填 `cty.String`）、`priority`（`cty.Number`）、`resources`（`cty.Map(cty.String)`）、`inputs`（`cty.Map(cty.String)`）、`secret_refs`（`cty.List(cty.String)`）、`payload`（`cty.String`）、`recovery_policy`（`cty.String`，默认 `"manual"`，仅允许 `"manual"`/`"automatic"`）、`parent_diag_depth`（`cty.Number`，默认 `0`）、`max_diag_depth`（`cty.Number`，默认 `1`）；
     - **`ctx.Err()` 优先 + 无条件 Fail-Closed**：`nib_run_task` 的 `Execute` 与 `Reconcile` 首行必须先检查 `if err := ctx.Err(); err != nil { return spi.ActionReceipt{}, err }`（满足 `conformance.CheckContextCancellation`），随后 `Execute` 无条件返回 `spi.ErrNibRequired`（绝不因误传 `ExecutionPureNetworkIO` 而在本地执行），`Reconcile` 返回 `ActionStatusUnknown`（或查询只读状态）；
  4. `reflex "nib_emergency_alert"`（`ExecutionPureNetworkIO`、`IdempotencyIdempotent`）：属性 `webhook_url`（必填 `cty.String`）、`token_ref`（可选 `SecretRef: true`）、`severity`（必填 `cty.String`）、`summary`（必填 `cty.String`）、`detail`（可选 `cty.String`）。
- **递归深度免疫校验函数 `ValidateDiagDepth(parentDepth, maxDepth int) (nextDepth int, err error)`**：
  - `maxDepth <= 0` 归一化为 `1`；`parentDepth < 0` 报错；`nextDepth = parentDepth + 1`；若 `parentDepth >= maxDepth` 返回明确错误 `ErrDiagDepthExceeded`，彻底阻断诊断风暴！

### 3.2 `providers/nib/emergency.go`（独立本地紧急求救通道）

- `emergencyAlertHandler` 实现 `plugin.ActionHandler`：
  - `Execute(ctx, req)`：首行检查 `if err := ctx.Err(); err != nil { return spi.ActionReceipt{}, err }`，再校验 `spi.RequireLocalSafe(req.Execution)`，直接向 `webhook_url` 发起受控超时（`<= 10s`）纯 HTTP POST，附带 `X-Nerv-Operation-ID: req.Causal.OperationID` 与可选 Bearer 鉴权（由 `deps.Secrets.Resolve` 实时解析，错误消息零明文泄露）；`2xx` → `ActionStatusSucceeded`、`400`/`404` → `ActionStatusFailed`、`429`/`5xx`/网络超时 → `ActionStatusUnknown`；
  - `Reconcile(ctx, operationID, remoteRef)`：首行检查 `if err := ctx.Err(); err != nil { return spi.ActionReceipt{}, err }`，返回 `ActionStatusUnknown`（Webhook 无只读对账端点时绝不盲目重复发送告警）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，`httptest` 零公网）

1. **`providers/nib/provider_test.go`（含 `TestNibProvider_Adversarial`）**：
   - **Probe 1（`pkg/plugin/conformance.RunProviderConformance` 全 4 原语验收）**：构造 `httptest.NewServer` 假 `nib` 与假 Webhook，在 `ProviderFixture` 显式设置 `AllowComplexOffload: true`（匹配 `nib_run_task` Schema）并覆盖全部 4 原语运行 `RunProviderConformance`，验证元数据、畸形游标、未知类型拒收、凭据零泄露与上下文取消传播（`Execute` & `Reconcile`）全绿；
   - **Probe 2（递归深度免疫防风暴）**：假 `nib` 返回 `nerv_diag_depth = 1` 的失败任务事件，断言 `nib_task_event` 输出 `diag_immune = true` 且 `ValidateDiagDepth(1, 1)` 返回 `ErrDiagDepthExceeded` 拦截二次自激；
   - **Probe 3（`nib` 全集群不可用时 `nib_emergency_alert` 独立送达）**：关闭假 `nib` Server（模拟全集群宕机）同时保持假 Webhook 在线，断言 `nib_emergency_alert` 仍 `ActionStatusSucceeded` 且携带正确 `X-Nerv-Operation-ID`；
   - **Probe 4（显式 `ErrNibRequired` Fail-Closed 与 `nib_run_task` 默认 `manual`）**：因 `AllowComplexOffload: true` 会跳过 `conformance` 的 `RequireLocalSafe` 检查，本探针显式注入阻断型 `HTTPClient`（断言 **0 次** 出站 HTTP 请求），分别验证 `nib_run_task`（无论传入 `ExecutionComplexOffload` 还是误传 `ExecutionPureNetworkIO`）与 `nib_emergency_alert`（传入 `ExecutionComplexOffload`）均返回 `errors.Is(err, spi.ErrNibRequired)`；并验证 `nib_run_task` 缺省 `recovery_policy == "manual"` 且非法值拒收；
   - **Probe 5（`go/parser` 零 `adapters/nib` 导入 + `depguard` 全局门禁收口）**：在 `provider_test.go` 中用 `go/parser` 静态断言 `providers/nib/*.go` 零导入 `sofa/nib`/`nib`/`adapters/nib`，执行 `go run ./scripts/check-go-quality.go` 确认 `depguard`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
