# 分片 047：`Answer` 三族概率胶囊、`JudgeEvaluator` SPI 与 `Constitution` 数据出境门禁

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §3.2 & §6.2、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md) 以及 [../stage6/038-directory-store-and-authz-policy.md](../stage6/038-directory-store-and-authz-policy.md)。
> **前置依赖**：Stage 1（`002` `internal/protocol` & `internal/spi`）、Stage 6（`038` `store.Visibility`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片冻结 Stage 7（Step 5）的全部 Speed 1 概率裁判契约与数据出境隐私边界（**100% 纯 Go、零网络 I/O、零数据库依赖、零 `nib` 导入**），为 `048` 评估池与 `049` `providers/typesafe` 提供不可变强类型底座：

1. **三族 `Answer` 胶囊、五态结果信封与求值投影（`internal/protocol/judge.go`）**：
   - 冻结 `ProbAnswer`（`[0, 1]` 二元概率，支持单问题或并行多 `Noul` 映射 `map[string]float64`）、`ClassAnswer`（离散类别概率分布 `map[string]float64`，要求非空、各项 `∈ [0, 1]`、总和 `|sum - 1.0| <= 1e-3` 且 `TopLabel` 满足 argmax）与 `ScoreAnswer`（强类型 `ScoreKindOrdinal` 带归一化等级分布与置信度、`ScoreKindScalar` 无界有限实数标量分，对齐 `nerv-v2.3.md` §2.1）；全面拒绝 `NaN` / `±Inf`！
   - 冻结五态 `JudgeOutcome`：`JudgeOutcomeAnswered`、`JudgeOutcomeAbstain`（主动拒判）、`JudgeOutcomeTimeout`、`JudgeOutcomeError`、`JudgeOutcomeStale`（返回时输入已过期），以及 `JudgeResultEnvelope`（含 `OperationID`、`Model`、`LatencyMS`、`PromptTokens`、`CompletionTokens`、`CostUSD` 与 `ObservedAt`）；冻结 `JudgeAnswer.EvalValue()` 投影契约，100% 对齐 `internal/lang/functions.go` 的 `prob_above` / `band_noul` / `match_answer` / `score_above`！
2. **`JudgeEvaluator` SPI（`internal/spi/judge.go`）**：
   - 冻结 `JudgeKind`（`noul`/`choice`/`score`）、`JudgeRequest`（强制校验 `Causal.Validate()`、非空白 `OperationID`/`Provider`/`JudgeType`/`Model`/`Text`、有效 `Kind`/`Execution`、`Timeout >= 0`、`choice` 至少 2 个非空选项）与 `JudgeEvaluator` 接口（`Evaluate(ctx, req) (protocol.JudgeResultEnvelope, error)`、`Kind() string`）；复用 `spi.RequireLocalSafe` 确保零 `nib` 环境下仅放行 `ExecutionPureNetworkIO`。
3. **纯函数 `Constitution` 数据出境与脱敏门禁（`internal/policy/constitution.go`）**：
   - 零外部 I/O，基于目录有效可见性（`store.Visibility` + `HasVaultFence`）、目标推理端点信任级别（`EndpointLocal` / `EndpointTrustedPrivate` / `EndpointExternalCloud`）与策略规则执行确定性裁决；
   - **默认 Fail-Closed 红线**：`HasVaultFence == true` 对 `EndpointExternalCloud` **无条件硬拒绝**（绝不可被白名单绕过！）；`VisibilityPrivate`（无 `VaultFence`）发往 `EndpointExternalCloud` 默认拒绝，仅当精确命中 `AllowPrivateCloudDirs` 时放行；对所有放行载荷**先执行内置与自定义正则凭据脱敏、再按 UTF-8 安全边界截断至 `MaxPayloadBytes`（默认 `32 KiB`）**（杜绝跨截断边界泄漏半截密钥！）。

- **绝对禁止事项**：
  - **严禁**在 `internal/protocol/`、`internal/spi/`、`internal/policy/` 中引入 `net/http`、`database/sql`、`modernc.org/sqlite` 或 `nib`；
  - **严禁**允许 `JudgeOutcomeAbstain`/`JudgeOutcomeTimeout`/`JudgeOutcomeError`/`JudgeOutcomeStale` 携带非 nil 的伪造 `Answer`（`Validate()` 必须拦截！）；
  - **严禁**允许 `ProbAnswer`/`ClassAnswer`/`ScoreAnswer` 接收 `math.NaN()` 或 `math.IsInf()`。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/protocol/judge.go` | `protocol` | `ProbAnswer`/`ClassAnswer`/`ScoreAnswer`、`JudgeOutcome`（五态）与 `JudgeResultEnvelope`（含 `Validate` 与深拷贝） |
| Create | `internal/protocol/judge_test.go` | `protocol_test` | 三族胶囊边界/`NaN`/`±Inf`/分布归一化与五态信封单测 |
| Create | `internal/spi/judge.go` | `spi` | `JudgeKind`、`JudgeRequest`（`Validate`）与 `JudgeEvaluator` SPI 接口 |
| Create | `internal/spi/judge_test.go` | `spi_test` | `JudgeRequest` 校验、锁定 `Model` 必填与 `RequireLocalSafe` 零 `nib` 门禁测试 |
| Create | `internal/policy/constitution.go` | `policy` | `EndpointTrust`、`EgressPolicy`、`EgressRequest`、`EgressDecision`、`EvaluateEgress`（含默认脱敏与长度上限） |
| Create | `internal/policy/constitution_test.go` | `policy_test` | `private`/`VaultFence` 出境阻断、凭据脱敏、零禁导检查与 5 探针对抗矩阵 `TestConstitutionAndJudgeProtocol_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/protocol/judge.go`（三族胶囊 + 五态信封）

- 冻结枚举与结构体：
  ```go
  type JudgeOutcome string
  const (
      JudgeOutcomeAnswered JudgeOutcome = "answered"
      JudgeOutcomeAbstain  JudgeOutcome = "abstain"
      JudgeOutcomeTimeout  JudgeOutcome = "timeout"
      JudgeOutcomeError    JudgeOutcome = "error"
      JudgeOutcomeStale    JudgeOutcome = "stale"
  )

  type ProbAnswer struct {
      Prob  *float64           `json:"prob,omitempty"`  // 单 Noul 问题 ∈ [0, 1]
      Probs map[string]float64 `json:"probs,omitempty"` // 并行独立多 Noul 问题，每项 ∈ [0, 1]
  }

  type ClassAnswer struct {
      Distribution map[string]float64 `json:"distribution"` // 非空，每项 ∈ [0, 1]，总和误差 <= 1e-3
      TopLabel     string             `json:"top_label"`    // 须为 Distribution 中的键
  }

  type ScoreKind string
  const (
      ScoreKindOrdinal ScoreKind = "ordinal"
      ScoreKindScalar  ScoreKind = "scalar"
  )

  type ScoreAnswer struct {
      Kind         ScoreKind          `json:"kind"`                   // "ordinal" | "scalar"
      Value        float64            `json:"value"`                  // 有限实数
      Confidence   float64            `json:"confidence"`             // ∈ [0, 1]
      Distribution map[string]float64 `json:"distribution,omitempty"` // ordinal 必填归一化分布；scalar 必须为空
  }

  type JudgeAnswer struct {
      Prob  *ProbAnswer  `json:"prob,omitempty"`
      Class *ClassAnswer `json:"class,omitempty"`
      Score *ScoreAnswer `json:"score,omitempty"`
  }

  type JudgeResultEnvelope struct {
      OperationID      string       `json:"operation_id"`
      Model            string       `json:"model"`
      Outcome          JudgeOutcome `json:"outcome"`
      Answer           *JudgeAnswer `json:"answer,omitempty"`
      ErrorMessage     string       `json:"error_message,omitempty"`
      LatencyMS        int64        `json:"latency_ms"`
      PromptTokens     int          `json:"prompt_tokens,omitempty"`
      CompletionTokens int          `json:"completion_tokens,omitempty"`
      CostUSD          float64      `json:"cost_usd,omitempty"`
      ObservedAt       time.Time    `json:"observed_at"`
  }
  ```
- 严格校验规则（`Validate()`）：
  - `JudgeAnswer` 必须**恰好**设置 `Prob`/`Class`/`Score` 中的一个（不可全空，不可同时设两个）；
  - `ProbAnswer` 必须**恰好**设置 `Prob` 或非空 `Probs`（不可全空或同时设两个），所有概率 `>= 0 && <= 1 && !math.IsNaN && !math.IsInf`；
  - `ClassAnswer` 各项合法、`|sum - 1.0| <= 1e-3`、`TopLabel` 非空存在于 `Distribution` 且**满足 argmax 不变量：`Distribution[TopLabel] + 1e-9 >= p` 对所有 `p` 成立**（允许并列最高值，拒绝非最大值冒充 `TopLabel`！）；提供 `TopProb() float64`；
  - `ScoreAnswer`：拒绝未知 `Kind`、非有限 `Value` 或越界 `Confidence`；`ScoreKindOrdinal` 要求 `Distribution` 非空且各项 `∈ [0, 1]` 有限且 `|sum - 1.0| <= 1e-3`；`ScoreKindScalar` 允许任意有限连续实数 `Value` 且**必须 `len(Distribution) == 0`**；
  - `JudgeResultEnvelope`：
    - `Outcome == JudgeOutcomeAnswered` 时 `Answer` **必填且合法**；
    - `Outcome ∈ {JudgeOutcomeAbstain, JudgeOutcomeTimeout, JudgeOutcomeError, JudgeOutcomeStale}` 时 **`Answer` 必须为 `nil`**（严防失败/过期态偷带伪造答案！）；
    - `LatencyMS >= 0`、`PromptTokens >= 0`、`CompletionTokens >= 0`、`CostUSD >= 0 && !NaN && !Inf`、`!ObservedAt.IsZero()`。
  - **与 `internal/lang/functions.go` 100% 对齐的求值投影 `JudgeAnswer.EvalValue() any`**：
    - `ProbAnswer`：单 `Prob` → 标量 `float64`（直接喂给 `prob_above`/`band_noul`）；多 `Probs` → 深拷贝 `map[string]float64`（支持 `prob_above(self.result.<q>, 0.80)`）；
    - `ClassAnswer`：返回 `map[string]any{"class": TopLabel, "label": TopLabel, "top_label": TopLabel, "prob": TopProb(), "distribution": cloneMap(Distribution)}`（与 `functions.go` `answerClassAndProbability` 100% 匹配！）；
    - `ScoreAnswer`：返回标量 `Value`（`float64`，直接喂给 `score_above`；完整 `ScoreAnswer` 元数据保留在信封中）。
  - 提供 `Clone()` 深拷贝 `Prob`/`Probs`/`ClassAnswer.Distribution`/`ScoreAnswer.Distribution` 指针与 map，防调用方修改污染缓存。

### 3.2 `internal/spi/judge.go`

- `JudgeKind`：`JudgeKindNoul = "noul"`、`JudgeKindChoice = "choice"`、`JudgeKindScore = "score"`；
- `JudgeRequest`：`OperationID`、`Provider`、`JudgeType`、`Kind JudgeKind`、`Model string`（必填非空白，对应 `[NERV001]`）、`Execution ExecutionClass`、`Timeout time.Duration`、`Text string`、`Criteria string`、`Options []string`、`Questions map[string]string`、`Causal protocol.CausalEnvelope`；
  - `Validate()` 严格校验：`Causal.Validate()`、非空白 `OperationID`/`Provider`/`JudgeType`/`Model`/`Text`、合法 `Kind` 与 `Execution`、`Timeout >= 0`、`Kind == JudgeKindChoice` 时要求 `len(Options) >= 2` 且每项非空白、`Questions` 非空时每条键值非空白；
- `JudgeEvaluator` 接口：`Evaluate(ctx context.Context, req JudgeRequest) (protocol.JudgeResultEnvelope, error)`、`Kind() string`。

### 3.3 `internal/policy/constitution.go`（纯函数出境与脱敏门禁）

- 枚举与结构体：
  - `EndpointTrust`：`EndpointLocal = "local"`、`EndpointTrustedPrivate = "trusted_private"`、`EndpointExternalCloud = "external_cloud"`；
  - `EgressPolicy`：`MaxPayloadBytes int`（默认 `32768`，`<= 0` 取默认）、`AllowPrivateCloudDirs []string`（仅适用于 `HasVaultFence == false` 的 `VisibilityPrivate` 目录，每项须经 `store.NormalizeDirPath` 校验）、`ExtraRedactPatterns []string`；
  - `EgressRequest`：`DirPath string`、`EffectiveVisibility store.Visibility`、`HasVaultFence bool`、`EndpointTrust EndpointTrust`、`EndpointHost string`、`Payload string`；
  - `EgressDecision`：`Allowed bool`、`Reason string`、`RedactedPayload string`、`RedactionCount int`、`Truncated bool`；
- 确定性判定顺序（`EvaluateEgress(pol EgressPolicy, req EgressRequest) (EgressDecision, error)`）：
  1. **前置策略与输入 Fail-Closed 校验**（在任何放行/拒绝分支之前）：校验 `req.EffectiveVisibility`、`req.EndpointTrust` 合法，经 `store.NormalizeDirPath` 校验 `req.DirPath` 与全部 `pol.AllowPrivateCloudDirs`，编译全部 `pol.ExtraRedactPatterns`（拒绝空白串或非法正则）；任一失败直接返回 `EgressDecision{Allowed: false, Reason: "invalid_egress_policy"}, err`；
  2. **出境权限硬门禁**：
     - 若 `req.EndpointTrust == EndpointExternalCloud && req.HasVaultFence`：**无条件硬拒绝** `Allowed: false, Reason: "vault_fence_blocks_external_egress"`（**绝不可被 `AllowPrivateCloudDirs` 绕过！**）；
     - 若 `req.EndpointTrust == EndpointExternalCloud && req.EffectiveVisibility == store.VisibilityPrivate`：仅当规范化 `req.DirPath` 精确命中 `pol.AllowPrivateCloudDirs` 时放行，否则返回 `Allowed: false, Reason: "private_dir_blocks_external_egress"`；
  3. **先脱敏、后截断**（严防密钥跨截断边界泄漏半截！）：对放行载荷执行内置凭据正则脱敏（`ghp_[A-Za-z0-9]{16,}`、`github_pat_[A-Za-z0-9_]{20,}`、`sk-[A-Za-z0-9_-]{16,}`、`(?i)bearer\s+[A-Za-z0-9._-]{12,}`、私钥块 `-----BEGIN [A-Z ]+ PRIVATE KEY-----`）及已编译的 `pol.ExtraRedactPatterns`，替换为 `[REDACTED]` 并统计 `RedactionCount`；
  4. 按 UTF-8 安全边界截断至 `MaxPayloadBytes`（不截断多字节 UTF-8 字符），置 `Truncated = true` 后返回 `Allowed: true`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/protocol/judge_test.go` & `internal/spi/judge_test.go`（Probe 1 & 2）**：
   - **Probe 1（三族胶囊数学边界、Argmax、`EvalValue` 投影与深拷贝隔离）**：覆盖 `ProbAnswer`（单值与并行多 `Noul`）、`ClassAnswer`（归一化成功、`sum = 0.85`/`1.20` 失败、非 argmax `TopLabel` 拒绝与并列最大值 `0.5/0.5` 放行）、`ScoreAnswer`（`ScoreKindOrdinal` 必填归一化 `Distribution`、`ScoreKindScalar` 拒绝非空 `Distribution`）、`NaN`/`±Inf` 拦截；验证 `EvalValue()` 投影键与 `functions.go` 100% 对齐及 `Clone()` 深拷贝隔离；
   - **Probe 2（五态信封互斥与 SPI 锁定门禁）**：验证 `JudgeOutcomeAbstain`/`Timeout`/`Error`/`Stale` 携带非 `nil` `Answer` 时 `Validate()` 报错；`JudgeRequest` 空白 `Model`/`Text`、非法 `Causal`、`choice` 少于 2 个非空选项、负 `Timeout` 均报错；`ExecutionComplexOffload` 被 `spi.RequireLocalSafe` 拦截。
2. **`internal/policy/constitution_test.go`（含 `TestConstitutionAndJudgeProtocol_Adversarial`，Probe 3–5）**：
   - **Probe 3（`VaultFence` 绝对硬拒绝、`private` 白名单与非法策略/路径 Fail-Closed）**：`HasVaultFence: true` 发往 `EndpointExternalCloud` **即使目录在 `AllowPrivateCloudDirs` 中亦无条件拒绝**；无围栏 `VisibilityPrivate` 仅放行精确命中 `AllowPrivateCloudDirs` 的目录；发往 `EndpointLocal`/`EndpointTrustedPrivate` 放行并脱敏；非法 `DirPath`、非法 `AllowPrivateCloudDirs`、空白或非法正则 `ExtraRedactPatterns`（如 `"[unclosed"`、`""`）均返回 `Allowed == false` + `err != nil`；
   - **Probe 4（先脱敏后截断与 UTF-8 安全边界）**：输入混含中文多字节字符、`ghp_...`、`sk-...`、`Bearer ...`、PEM 私钥头以及跨 `MaxPayloadBytes` 边界的密钥，断言全部替换为 `[REDACTED]`、`RedactionCount >= 4`、零半截密钥残留，且截断后仍为合法 UTF-8（`utf8.ValidString == true`）；
   - **Probe 5（零禁导红线与全局门禁收口）**：断言 `internal/protocol`、`internal/spi`、`internal/policy` 非测试源码零导入 `net/http`/`database/sql`/`modernc.org/sqlite`/`nib`；执行 `go run ./scripts/check-go-quality.go --full` 全绿 `< 30s` 且三大 TLA+ 0s 跳过。
