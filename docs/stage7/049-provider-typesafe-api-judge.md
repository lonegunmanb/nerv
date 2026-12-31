# 分片 049：`providers/typesafe` 纯网络 HTTP API 概率裁判 Provider（`Noul` / `Choice` / `Score`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §5.1、[../stage4/029-pkg-plugin-sdk.md](../stage4/029-pkg-plugin-sdk.md)、[047-judge-answer-protocol-and-constitution-egress.md](./047-judge-answer-protocol-and-constitution-egress.md) 以及 [048-speed1-judge-pool-and-engine-wiring.md](./048-speed1-judge-pool-and-engine-wiring.md)。
> **前置依赖**：Stage 4（`029` `pkg/plugin`）、Stage 7（`047` `protocol/judge.go` + `spi/judge.go` + `policy/constitution.go`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片落地 `nerv` 首个纯网络 HTTP API 概率裁判插件 **`providers/typesafe`**（**100% 零 `nib`、零本地模型/CGo、零真实公网测试依赖**），实现 `typesafe_noul`、`typesafe_choice` 与 `typesafe_score` 三族裁判 Schema 注册与 `spi.JudgeEvaluator` 执行器：

1. **Provider 注册与安全配置（`providers/typesafe/provider.go`）**：
   - 实现完整 `029` `plugin.Provider` 接口（`var _ plugin.Provider = (*Provider)(nil)`，`Name()` 返回 `"typesafe"`、`Schemas()` 返回带 `ExecutionPureNetworkIO` 与 `OutputAnswers`/`DynamicAnswerAttr` 完整 `[NERV003]` 元数据的 3 个 `KindJudge` Schema、`NewPoller`/`NewActionHandler` 返回明确不支持错误）；
   - 配置通过 `base_url`（去尾斜杠防 `//v1/judge`、非回环强 HTTPS、禁内嵌凭据/Query/Fragment）、`token_ref`（在 `NewEvaluator` 校验 `plugin.ParseSecretRef` 与非 nil `deps.Secrets`，于 `Evaluate(ctx, req)` 期解析，严禁明文密钥！）、可选 `endpoint_trust`（校验合法三枚举；为空时按 `netip.ParseAddr(host).IsLoopback()` / `localhost` 推导 `EndpointLocal`，其余保守默认 `EndpointExternalCloud`！）与可选 `model`。
2. **纯网络 HTTP `JudgeEvaluator`（`providers/typesafe/evaluator.go`）**：
   - 实现 `spi.JudgeEvaluator`（`Kind() == "typesafe"`），支持当 `req.Timeout > 0` 时派生 `context.WithTimeout(ctx, req.Timeout)`，调用 `POST <base_url>/v1/judge`（带 `Idempotency-Key: <OperationID>`、`Authorization: Bearer <token>` 与有界响应体读取 `io.LimitReader(resp.Body, 1<<20)`）；
   - **严格 `(validEnvelope, nil)` 返回契约与五态 Fail-Closed 归一化**（与 `048` `judgepool` 无缝对接）：
     - 仅在调用前 `req.Validate()` 失败时返回 `(zero, err)`；**所有运行期结果（`Answered` / `Abstain` / `Timeout` / `Error`）均返回 `(validEnvelope, nil)`**（确保 `env.Validate() == nil`、`LatencyMS >= 0`、`ObservedAt` 填齐、`ErrorMessage` 抹除任何 token），防止 `048` 将 `Abstain` 误判为 `Error` 或丢失耗时/错误信息！
     - 响应声明 `abstain: true` → `JudgeOutcomeAbstain`（`Answer: nil`）；`context.DeadlineExceeded` → `JudgeOutcomeTimeout`（`Answer: nil`）；HTTP `429`/5xx/4xx、网络错、畸形 JSON、缺失 `*float64` 数值字段、未知 `option` 键、缺失并行 `questions` 键、概率越界/`NaN`/归一化失败 → 全部返回 `JudgeOutcomeError`（`Answer: nil`，绝不伪造 `0.0` 或置信度！）；
     - `typesafe_choice` 采用确定性 argmax（并列最大值按标签字典序稳定 tie-break），并经 `env.Validate()` 终验后返回。

- **绝对禁止事项**：
  - **严禁**在 `providers/typesafe` 中导入 `nib`、SQLite、`internal/runtime/engine` 或执行 `os/exec`；
  - **严禁**在单测中发起真实公网请求（100% 基于 `httptest.NewServer` + 注入 `deps.HTTPClient`）；
  - **严禁**将未声明的明文 `token` 写入日志、错误字符串或 `JudgeResultEnvelope.ErrorMessage`。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `providers/typesafe/provider.go` | `typesafe` | `Config`、`NewProvider`/`Provider`（完整 `plugin.Provider` 4 方法与 `OutputAnswers` 元数据、`BaseURL` 规范化与 `NewEvaluator`） |
| Create | `providers/typesafe/evaluator.go` | `typesafe` | `Evaluator`（实现 `spi.JudgeEvaluator`：`POST /v1/judge`、并行 `Noul`/`Choice`/`Score` 响应解码与五态 Fail-Closed 终验） |
| Create | `providers/typesafe/typesafe_test.go` | `typesafe_test` | 基于 `httptest.NewServer` 的三族裁判、`abstain`、`429`/超时/畸形 JSON 与 5 探针对抗矩阵 `TestTypesafeProvider_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/typesafe/provider.go`

- `Config` 结构：
  ```go
  type Config struct {
      BaseURL       string               `json:"base_url"`                 // 必填 http(s) URL（非回环拒绝 http:// 明文！）
      TokenRef      string               `json:"token_ref,omitempty"`      // 可选；经 deps.Secrets 解析
      EndpointTrust policy.EndpointTrust `json:"endpoint_trust,omitempty"` // 空时回环推导 local，其余默认 external_cloud
      DefaultModel  string               `json:"model,omitempty"`          // 可选默认模型快照
  }
  ```
- **安全传输、尾斜杠规范化与 `EndpointTrust` 校验**：
  - `BaseURL` 去首尾空白经 `url.Parse` 校验：`Scheme` 为 `http`/`https`、非空 `u.Hostname()`、`u.User == nil`、`u.RawQuery == ""`、`u.Fragment == ""`；非回环主机（非 `localhost` 且 `!netip.ParseAddr(host).IsLoopback()`）强制 `https`；**剥离尾斜杠 `strings.TrimRight(baseURL, "/")`**（使 `https://api.example.com/` 确定性拼出 `https://api.example.com/v1/judge` 零双斜杠！）；
  - `EndpointTrust` 非空时校验属于 `{EndpointLocal, EndpointTrustedPrivate, EndpointExternalCloud}`（非法值 Fail-Closed 报错）；为空时回环推导 `EndpointLocal`，其余保守默认 `EndpointExternalCloud`；
  - `TokenRef` 非空时校验 `plugin.ParseSecretRef(cfg.TokenRef)` 且要求 `deps.Secrets != nil`（在 `Evaluate(ctx, req)` 期调用 `deps.Secrets.Resolve` 兼容取消与密钥轮换）；
- **`plugin.Provider` 完整实现（`var _ plugin.Provider = (*Provider)(nil)` + `NewProvider() *Provider`）**：
  - `Name() string` → `"typesafe"`；
  - `Schemas() []plugin.BlockSchema` 返回 3 个 `KindJudge` + `Execution: plugin.ExecutionPureNetworkIO` + `Provider: "typesafe"` Schema（**注意：`model` 是 `internal/lang/block_external.go` 内置非业务属性，绝不在 `Schema.Attributes` 中标 `Required: true`！**）：
    - `typesafe_noul`：属性 `text`（必填）、`criteria`（可选）、`questions`（可选 map）；`OutputAnswers: {"answer": plugin.AnswerProb}`、`DynamicAnswerAttr: "questions"`、`DynamicAnswerKind: plugin.AnswerProb`；
    - `typesafe_choice`：属性 `text`（必填）、`options`（必填 string list）、`criteria`（可选）；`OutputAnswers: {"answer": plugin.AnswerClass}`；
    - `typesafe_score`：属性 `text`（必填）、`scale`（可选 HCL 元数据 `"ordinal"`/`"scalar"`；`047` `spi.JudgeRequest` 保持冻结无 `ScoreKind` 字段，调用方可在 `req.Criteria` 中传递量表说明）、`criteria`（可选）；`OutputAnswers: {"answer": plugin.AnswerScore}`；
  - `NewPoller(...)` 与 `NewActionHandler(...)` 返回明确不支持错误；
- `NewEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (*Evaluator, policy.EndpointTrust, string, error)`：解析配置、验证 URL/传输安全/`TokenRef` 并返回 `(evaluator, trust, host, nil)`（直接对接 `048` `EngineConfig.JudgeResolver` 返回 `engine.JudgeBinding`！）。

### 3.2 `providers/typesafe/evaluator.go`

- 编译期断言：`var _ spi.JudgeEvaluator = (*Evaluator)(nil)`；
- **前置 `DefaultModel` 补齐与 `req.Timeout`**：若 `req.Model == ""` 且 `cfg.DefaultModel != ""` 先补齐 `req.Model = cfg.DefaultModel` 再调 `req.Validate()`（不合法返回 `(zero, err)`）；当 `req.Timeout > 0` 时派生 `evalCtx, cancel := context.WithTimeout(ctx, req.Timeout); defer cancel()`；
- 线协议请求（`POST <base_url>/v1/judge`）：
  ```json
  {
    "operation_id": "...",
    "model": "gpt-4o-mini-2024-07-18",
    "kind": "noul | choice | score",
    "text": "...",
    "criteria": "...",
    "options": ["bug_report", "question"],
    "questions": {"mentions_delay": "Does it mention a delay?"}
  }
  ```
- 线协议响应（`io.LimitReader(resp.Body, 1<<20)` 严格限流；**`prob`/`value`/`confidence` 全部解码为 `*float64` 指针，彻底杜绝残缺 JSON 静默伪造 `0.0` 分数！**）：
  ```json
  {
    "abstain": false,
    "prob": 0.87,
    "probs": {"mentions_delay": 0.91, "mentions_reissue": 0.12},
    "distribution": {"bug_report": 0.82, "question": 0.18},
    "score_kind": "ordinal",
    "value": 4.0,
    "confidence": 0.88,
    "usage": {"prompt_tokens": 120, "completion_tokens": 14, "cost_usd": 0.0004}
  }
  ```
- **严格解码、`(validEnvelope, nil)` 契约与防幻觉校验**：
  - `abstain == true` → 返回 `(JudgeResultEnvelope{Outcome: JudgeOutcomeAbstain, Answer: nil, ...}, nil)`；
  - `errors.Is(err, context.DeadlineExceeded) || errors.Is(evalCtx.Err(), context.DeadlineExceeded)` → 返回 `(JudgeResultEnvelope{Outcome: JudgeOutcomeTimeout, Answer: nil, ...}, nil)`；
  - `JudgeKindNoul`：若 `len(req.Questions) > 0`，要求响应 `probs` 精确包含所有 `req.Questions` 键且无多余/缺失键；否则要求 `prob != nil`；
  - `JudgeKindChoice`：要求响应 `distribution` 非空且每个键均在 `req.Options` 中（拒绝模型幻觉造出未声明选项！），计算确定性 argmax `TopLabel`（值差 `<= 1e-12` 时按字典序取小者）；
  - `JudgeKindScore`：要求 `value != nil && confidence != nil`（缺任一字段即 Fail-Closed 返回 `JudgeOutcomeError`，绝不伪造 `0.0`！），构造 `protocol.ScoreAnswer{Kind, Value: *value, Confidence: *confidence, Distribution}`；
  - 所有构造结果均调用 `env.Validate()` 终验；任一校验失败返回 `(JudgeResultEnvelope{Outcome: JudgeOutcomeError, Answer: nil, ...}, nil)`，且错误文案绝不回显 `token`！

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，全部基于 `httptest.NewServer`）

`providers/typesafe/typesafe_test.go`（含 `TestTypesafeProvider_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（三族正向闭环：并行 `Noul`、`Choice` 确定性 argmax、`Score` 有序/标量）**：
   - 验证 `typesafe_noul` 单问题与并行多问题（`mentions_delay` + `mentions_reissue`）完整解码且透传 `Idempotency-Key` 与锁定 `model`；
   - 验证 `typesafe_choice` 归一化分布、并列最大值字典序稳定 tie-break 以及经 `EvalValue()` 对接 `match_answer`；
   - 验证 `typesafe_score` 覆盖 `ScoreKindOrdinal`（含分布）与 `ScoreKindScalar`（无分布）。
2. **Probe 2（`abstain`、`429`/5xx、超时与超大响应体 Fail-Closed）**：
   - 假服务返回 `{"abstain": true}` → 断言 `JudgeOutcomeAbstain` 且 `Answer == nil`；
   - 返回 `429 Too Many Requests` / `502 Bad Gateway` → 断言 `JudgeOutcomeError` 且 `Answer == nil`；
   - 假服务阻塞超 `req.Timeout` → 断言 `JudgeOutcomeTimeout` 且 `Answer == nil`；
   - 假服务吐出 `> 1 MiB` 垃圾体 → 被 `LimitReader` 截断并 Fail-Closed 返回 `JudgeOutcomeError`。
3. **Probe 3（模型幻觉选项、缺失并行问题键、残缺 `Score` 字段与概率越界拦截）**：
   - `Choice` 响应返回不在 `req.Options` 中的幻觉标签 `"invented_label"` → 返回 `(JudgeOutcomeError, nil)`；
   - 并行 `Noul` 缺失某个 `req.Questions` 键或返回 `prob: 1.5` / `sum != 1.0` → 返回 `(JudgeOutcomeError, nil)`；
   - `Score` 响应返回 `{"score_kind": "scalar"}` 缺失 `value` 或 `confidence` → 因 `*float64` 指针为 `nil` Fail-Closed 返回 `(JudgeOutcomeError, nil)`（绝不伪造 `0.0`！）。
4. **Probe 4（安全传输、尾斜杠规范化、凭据不泄露与 `EndpointTrust` 自动推导）**：
   - 非回环明文 `http://api.example.com`、内嵌凭据 `https://u:p@api.example.com`、非法 `endpoint_trust` 或 `token_ref != ""` 且 `deps.Secrets == nil` 均被 `NewEvaluator` 拒绝；
   - `http://127.0.0.1:8080/`（带尾斜杠）规范化为 `http://127.0.0.1:8080/v1/judge`（无双斜杠）并自动推导 `EndpointLocal`，`https://api.example.com/` 自动推导 `EndpointExternalCloud`；
   - 模拟 500 错误响应检查 `ErrorMessage` 绝不包含解析后的 Bearer Token 明文。
5. **Probe 5（`plugin.Registry` 零冲突注册、`[NERV003]` 元数据、零 `nib`/SQLite 与全局门禁收口）**：
   - 将 `typesafe.NewProvider()` 注册进 `plugin.NewRegistry()` 并调用 `reg.RegisterSchemas(schemaReg)`，验证 3 个 `KindJudge` Schema 含完整 `OutputAnswers`/`DynamicAnswerAttr` 且 `NewPoller`/`NewActionHandler` 返回明确不支持错误；
   - 断言 `providers/typesafe` 零导入 `nib`/SQLite/`os/exec`；执行 `go run ./scripts/check-go-quality.go --full` 全绿 `< 30s` 且三大 TLA+ 0s 跳过。
