# 分片 018：`internal/actor/reflex/domain` Speed 0 三级 `require` 重验与 `Unknown -> Reconciling` 内核

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.5 & §3.4 & §6.1，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 II、V、VI。
> **前置依赖**：Stage 1（`002` `internal/protocol` 与 `tools/hookspurity`）。本分片仅导入 Go 标准库 + `internal/protocol`（**严禁导入 `internal/spi`** 以 100% 通过 `tools/hookspurity` `HP002`！）。
> **工作量预算**：`C=3, B=2, L=0 (0 LOC), S=5, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建 `ReflexActor` 的纯内存确定性 Speed 0 领域内核 `internal/actor/reflex/domain`（受 `tools/hookspurity` `HP001`–`HP005` 100% 静态守护），严格实现 v2.3 §2.5、§3.4 与 §6.1 的副作用安全契约：

1. **六元组因果 + 三级 `require` 提交前重验（`EvaluateAndDispatch`）**：在发起外部动作前依次校验（1）授权与存活（`AuthzEpoch` + 未撤权）、（2）最新业务前提 `condition`、（3）关键依赖字段摘要 `unchanged`，任一级不通过确定性中止于 `PhaseAborted`；按 `OperationID` 严格幂等防重放。
2. **撤权零新动作 + 在途回执 100% 吸收（`OnRevoke` + `OnReceipt`）**：规则撤权后严禁发起任何新外部动作或重放，但对已处于 `PhaseDispatched`/`PhaseReconciling` 的在途回执必须 100% 吸收、持久化与对账，绝不失忆。
3. **三档幂等与 `Unknown -> Reconciling` 对账状态机（`OnReceipt` + `OnReconcileResult`）**：
   - `ModeIdempotent`：失联/可重试错按确定性 `OperationID` 自动重试；
   - `ModeReconcilable`：遇 `409`/`412`（`OutcomeConflict`）安全中止交回 `gate` 重评；遇失联/不确定错先入 `PhaseReconciling` 执行只读对账再决定确认成功或补发；
   - `ModeNonReplayable`（含默认 `nib_run_task`）：遇失联/可重试错**必停于 `PhaseUnknown` 并转人工裁决（`DecisionManualReview`），严禁盲目重放**。

- **绝对禁止事项**：
  - **严禁**导入 `internal/spi`、`internal/actorrt`、`context`、`net`、`os`、`sync` 或调用 `time.Now()`（`tools/hookspurity` `HP001`–`HP005` 必须 0 告警）；
  - **严禁**为 `ReflexState` 等含指针字段结构体定义指针接收者方法（遵守 `HP005`）；
  - **严禁**在本分片编写 `contracts/actors/reflex_spec.go` TLA+ 规约（留给 Stage 3）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/actor/reflex/domain/reflex.go` | `domain` | `ReflexPhase`、`IdempotencyMode`、`RequireSnapshot`、`ReflexState`（值接收者 `Clone()`）、`ReflexDecision` 与 4 大纯归约函数 |
| Create | `internal/actor/reflex/domain/reflex_test.go` | `domain_test` | 三级 `require`、撤权在途吸收、三档幂等、`Unknown->Reconciling`、CAS `409` 中止与 5 探针对抗矩阵 `TestReflexDomain_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/actor/reflex/domain/reflex.go`

- 枚举与纯值结构体（全部零指针接收者方法，切片/map 零 `omitempty`）：
  ```go
  type ReflexPhase string
  const (
      PhaseIdle         ReflexPhase = "IDLE"
      PhaseDispatched   ReflexPhase = "DISPATCHED"
      PhaseUnknown      ReflexPhase = "UNKNOWN"
      PhaseReconciling  ReflexPhase = "RECONCILING"
      PhaseSucceeded    ReflexPhase = "SUCCEEDED"
      PhaseAborted      ReflexPhase = "ABORTED"
      PhaseManualReview ReflexPhase = "MANUAL_REVIEW"
  )

  type IdempotencyMode string
  const (
      ModeIdempotent    IdempotencyMode = "idempotent"
      ModeReconcilable  IdempotencyMode = "reconcilable"
      ModeNonReplayable IdempotencyMode = "non_replayable"
  )

  type RequireSnapshot struct {
      ActiveAuthzEpoch uint64            `json:"active_authz_epoch"`
      RuleRevoked      bool              `json:"rule_revoked"`
      ConditionMet     bool              `json:"condition_met"`
      ExpectedDigests  map[string]string `json:"expected_digests"`
      CurrentDigests   map[string]string `json:"current_digests"`
  }

  type ReflexState struct {
      Phase         ReflexPhase             `json:"phase"`
      OperationID   string                  `json:"operation_id"`
      Mode          IdempotencyMode         `json:"mode"`
      Causal        protocol.CausalEnvelope `json:"causal"`
      Revoked       bool                    `json:"revoked"`
      MinAuthzEpoch uint64                  `json:"min_authz_epoch"`
      RemoteRef     string                  `json:"remote_ref,omitempty"`
      Attempt       uint64                  `json:"attempt"`
      LastError     string                  `json:"last_error,omitempty"`
      UpdatedAt     *time.Time              `json:"updated_at,omitempty"`
  }

  type DecisionKind string
  const (
      DecisionNoOp          DecisionKind = "NOOP"
      DecisionExecute       DecisionKind = "EXECUTE"
      DecisionReconcile     DecisionKind = "RECONCILE"
      DecisionEmitSucceeded DecisionKind = "EMIT_SUCCEEDED"
      DecisionAbort         DecisionKind = "ABORT"
      DecisionManualReview  DecisionKind = "MANUAL_REVIEW"
  )

  type ReflexDecision struct {
      Kind   DecisionKind `json:"kind"`
      Reason string       `json:"reason,omitempty"`
  }

  type ReceiptOutcome string
  const (
      OutcomeSucceeded      ReceiptOutcome = "SUCCEEDED"
      OutcomeConflict       ReceiptOutcome = "CONFLICT"
      OutcomeRetryableError ReceiptOutcome = "RETRYABLE_ERROR" // 已确认未生效的可重试拒绝
      OutcomeFatalError     ReceiptOutcome = "FATAL_ERROR"
      OutcomeLost           ReceiptOutcome = "LOST"            // 传输超时/失联等无法排除远端已生效的不确定结果
  )

  type ReceiptInput struct {
      OperationID  string         `json:"operation_id"`
      Outcome      ReceiptOutcome `json:"outcome"`
      RemoteRef    string         `json:"remote_ref,omitempty"`
      ErrorMessage string         `json:"error_message,omitempty"`
  }

  type ReconcileOutcome string
  const (
      ReconcileConfirmedSucceeded   ReconcileOutcome = "CONFIRMED_SUCCEEDED"
      ReconcileConfirmedNotExecuted ReconcileOutcome = "CONFIRMED_NOT_EXECUTED"
      ReconcileStillPending         ReconcileOutcome = "STILL_PENDING"
      ReconcileIndeterminate        ReconcileOutcome = "INDETERMINATE"
  )

  type ReconcileInput struct {
      OperationID  string           `json:"operation_id"`
      Outcome      ReconcileOutcome `json:"outcome"`
      RemoteRef    string           `json:"remote_ref,omitempty"`
      ErrorMessage string           `json:"error_message,omitempty"`
  }
  ```
- **共享校验约定**：
  - `func (s ReflexState) Clone() ReflexState`（值接收者深拷贝 `UpdatedAt` 指针）；
  - 全部 4 个归约函数入口调用 `normalizePhase(cur.Phase)`（`""` → `PhaseIdle`，未知阶段 fail-closed 返回错误且零修改 `cur`）并校验 `!logicalNow.IsZero()`；所有无操作返回保持 `next.Phase = phase` 且不改 `UpdatedAt`，所有状态变更路径均写入 `now := logicalNow.UTC(); next.UpdatedAt = &now`。
- **四大纯归约函数**：
  1. `EvaluateAndDispatch(cur ReflexState, causal protocol.CausalEnvelope, mode IdempotencyMode, req RequireSnapshot, logicalNow time.Time) (ReflexState, ReflexDecision, error)`：
     - 校验 `causal.Validate()` 与合法 `mode`；若 `cur.OperationID != "" && cur.OperationID != causal.OperationID` 返回明确错误（防跨 `OperationID` 串扰 — Probe 2）；
     - 若 `phase != PhaseIdle`：幂等返回 `(next, ReflexDecision{Kind: DecisionNoOp}, nil)`（绝不重复派发）；
     - **三级 `require` 重验**（顺序固定，任一不通过置 `next.Phase = PhaseAborted`、`next.OperationID = causal.OperationID`、`next.Causal = causal`、`next.UpdatedAt = &now` 返回 `DecisionAbort`）：
       1. Level 1（授权与存活）：`cur.Revoked || req.RuleRevoked || req.ActiveAuthzEpoch == 0 || causal.AuthzEpoch != req.ActiveAuthzEpoch || (cur.MinAuthzEpoch > 0 && causal.AuthzEpoch < cur.MinAuthzEpoch)` → `Reason: "authz_revoked_or_stale"`；
       2. Level 2（当前业务前提）：`!req.ConditionMet` → `Reason: "condition_false"`；
       3. Level 3（关键依赖未篡改）：按排序键遍历 `req.ExpectedDigests`，若任一键或期望摘要为空白（`strings.TrimSpace(k) == "" || strings.TrimSpace(exp) == ""`，防 `"" == ""` 绕过！）或在 `req.CurrentDigests` 中缺失/值不等（`curVal, ok := req.CurrentDigests[k]; !ok || curVal != exp`）→ `Reason: "dependency_changed"`；
     - 三级全通过：`next.Phase = PhaseDispatched`、`next.OperationID = causal.OperationID`、`next.Mode = mode`、`next.Causal = causal`、`if causal.AuthzEpoch > next.MinAuthzEpoch { next.MinAuthzEpoch = causal.AuthzEpoch }`、`next.Attempt = 1`、`next.UpdatedAt = &now`，返回 `DecisionExecute`。
  2. `OnReceipt(cur ReflexState, receipt ReceiptInput, logicalNow time.Time) (ReflexState, ReflexDecision, error)`：
     - 校验 `strings.TrimSpace(receipt.OperationID) != ""`、`receipt.Outcome` 合法；若 `cur.OperationID != "" && receipt.OperationID != cur.OperationID` 返回错误；
     - 仅当 `phase == PhaseDispatched || phase == PhaseReconciling` 时处理回执（其余阶段幂等返回 `DecisionNoOp`）；在活跃阶段额外校验 `cur.OperationID != ""` 与 `cur.Mode` 为合法枚举；
     - **撤权在途吸收与防失忆铁律**：无论 `cur.Revoked` 真假，均先处理确定性结果：
       - `OutcomeSucceeded` → `PhaseSucceeded`、`RemoteRef = receipt.RemoteRef`、返回 `DecisionEmitSucceeded`；
       - `OutcomeConflict`（`409`/`412`）→ `PhaseAborted`、`LastError = receipt.ErrorMessage`、返回 `DecisionAbort`；
       - `OutcomeFatalError` → `PhaseManualReview`、`LastError = receipt.ErrorMessage`、返回 `DecisionManualReview`；
       - `OutcomeRetryableError` / `OutcomeLost`：
         - 若 **`cur.Mode == ModeNonReplayable`**：**必停于 `PhaseUnknown`**、`LastError = receipt.ErrorMessage`、返回 `DecisionManualReview`（绝不自动重放！）；
         - 若 `cur.Revoked == true`（已撤权，严禁发起新外部写动作！）：
           - 遇 `OutcomeLost`（无法排除远端已生效）：对 **`ModeReconcilable` 与 `ModeIdempotent` 均转入 `PhaseReconciling` + `DecisionReconcile`**（只读对账防失忆，零新写！）；
           - 遇 `OutcomeRetryableError`（已确认未生效）：转 `PhaseAborted` + `DecisionAbort`；
         - 若 `!cur.Revoked`：
           - `ModeIdempotent`：`next.Phase = PhaseDispatched`、`next.Attempt++`、返回 `DecisionExecute`；
           - `ModeReconcilable`：`next.Phase = PhaseReconciling`、返回 `DecisionReconcile`。
  3. `OnReconcileResult(cur ReflexState, res ReconcileInput, logicalNow time.Time) (ReflexState, ReflexDecision, error)`：
     - 校验 `strings.TrimSpace(res.OperationID) != ""`、`res.Outcome` 合法；若 `cur.OperationID != "" && res.OperationID != cur.OperationID` 返回错误；
     - 仅当 `phase == PhaseUnknown || phase == PhaseReconciling` 时处理（其余阶段幂等 `DecisionNoOp`）；在活跃阶段额外校验 `cur.OperationID != ""` 与 `cur.Mode` 合法；
     - `ReconcileConfirmedSucceeded` → `PhaseSucceeded`、`RemoteRef = res.RemoteRef`、返回 `DecisionEmitSucceeded`（即使 `cur.Revoked == true` 也 100% 吸收确认结果！）；
     - `ReconcileConfirmedNotExecuted`：若 `cur.Revoked` → `PhaseAborted` + `DecisionAbort`（撤权后严禁补发！）；否则若 `cur.Mode == ModeNonReplayable` → `PhaseManualReview` + `DecisionManualReview`；否则 → `PhaseDispatched`、`next.Attempt++`、`DecisionExecute`；
     - `ReconcileStillPending` → 显式置 `next.Phase = PhaseReconciling`、返回 `DecisionReconcile`（无论先前为 `PhaseUnknown` 或 `PhaseReconciling` 均明确收敛至 `PhaseReconciling`）；
     - `ReconcileIndeterminate` → `PhaseManualReview`、`LastError = res.ErrorMessage`、`DecisionManualReview`。
  4. `OnRevoke(cur ReflexState, newAuthzEpoch uint64, logicalNow time.Time) (ReflexState, error)`：
     - 校验 `newAuthzEpoch > 0`、`!logicalNow.IsZero()` 且不回退（`newAuthzEpoch >= cur.MinAuthzEpoch && newAuthzEpoch >= cur.Causal.AuthzEpoch`）；
     - 置 `next.Phase = phase`（规范化零值 `""` 为 `PhaseIdle`）、`next.Revoked = true`、`next.MinAuthzEpoch = newAuthzEpoch`、`next.UpdatedAt = &now`；**绝不覆盖 `PhaseDispatched`/`PhaseReconciling` 状态**。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/actor/reflex/domain/reflex_test.go`（含核心单测与 `TestReflexDomain_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **三级 `require` 重验与幂等（Probe 1 & 2）**：
   - 三级全通过 → `PhaseDispatched` + `DecisionExecute` 且推进 `MinAuthzEpoch = causal.AuthzEpoch`；重复同 `OperationID` 返回 `DecisionNoOp`；不同 `OperationID` 报错；
   - Level 1（`RuleRevoked` / `AuthzEpoch` 过期）、Level 2（`ConditionMet == false`）、Level 3（摘要不等、键缺失、或空摘要 `{"head_sha": ""}`）均中止于 `PhaseAborted` + 精准 `Reason`。
2. **撤权后零新动作 + 100% 吸收在途回执与只读对账（Probe 1 & 3）**：
   - `PhaseIdle` 撤权后调用 `EvaluateAndDispatch` → `PhaseAborted`（零新动作）；
   - `PhaseDispatched` 期间调用 `OnRevoke`（含 `newAuthzEpoch < causal.AuthzEpoch` 回退拒绝校验）→ 状态保持 `PhaseDispatched` → 随后到达 `OutcomeSucceeded` 仍 100% 吸收转入 `PhaseSucceeded`；
   - **`ModeReconcilable` 与 `ModeIdempotent` 撤权后遇 `OutcomeLost`** → 均转入只读对账 `PhaseReconciling` + `DecisionReconcile`；对账回报 `ReconcileConfirmedNotExecuted` → `PhaseAborted`（绝不补发！），回报 `ReconcileConfirmedSucceeded` → `PhaseSucceeded`（不失忆！）。
3. **三档幂等、CAS `409`、`OperationID` 隔离与 `non_replayable` 必停 `Unknown`（Probe 2, 3 & 4）**：
   - `ModeIdempotent` 遇 `OutcomeLost` 自动重放（`Attempt++`, `DecisionExecute`）；
   - `ModeReconcilable` 遇 `OutcomeConflict`（`409`/`412`）中止于 `PhaseAborted`；遇 `OutcomeLost` 入 `PhaseReconciling` → `ReconcileConfirmedNotExecuted` 补发；
   - `ModeNonReplayable` 遇 `OutcomeLost`/`OutcomeRetryableError` **必停于 `PhaseUnknown`** + `DecisionManualReview`；
   - `OnReceipt` 与 `OnReconcileResult` 传入空白或不匹配 `OperationID` 均 fail-closed 报错；`PhaseUnknown` 收到 `ReconcileStillPending` 明确转入 `PhaseReconciling`。
4. **损坏状态防 panic、深拷贝、无死代码与纯度门禁**：
   - 未知枚举、零值 `logicalNow`、非法 `CausalEnvelope`、`Clone()` 深拷贝隔离与全部导出符号均覆盖（满足 `deadcode -test`）；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 **`tools/hookspurity`（`HP001`–`HP005`，零 `internal/spi` 导入）**、`tmgocheck` 与全部单测 0 告警全绿且 `< 30s`。
