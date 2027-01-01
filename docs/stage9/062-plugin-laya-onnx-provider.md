# 分片 062：`nerv-provider-laya` 本地 ONNX 概率裁判独立 `go-plugin`（路线 A：Go + CGo + ONNX）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[060-plugin-grpc-protocol-and-sdk.md](./060-plugin-grpc-protocol-and-sdk.md) 以及既有 [../../providers/typesafe/provider.go](../../providers/typesafe/provider.go)、[../../providers/typesafe/evaluator.go](../../providers/typesafe/evaluator.go)。
> **前置依赖**：Stage 7（`047`–`049` `Answer`/Judge SPI）、Stage 9（`060` `pkg/plugin/rpc`；与 `061` 并行）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在**独立子模块 `plugins/nerv-provider-laya/`（独立 `go.mod`）**中交付 Apache-2.0 开源本地直觉裁判 **Laya** 的 `hashicorp/go-plugin` 进程外插件，实现零 API 账单、毫秒级单次前向推理（0 输出 Token）平替云端 `providers/typesafe`，同时 100% 守护主仓库 `cmd/nerv` 的 `CGO_ENABLED=0` 纯 Go 与零崩溃传染红线：

1. **三题型完全对齐 `providers/typesafe` 与 `plugin` 公共 `Answer` 胶囊（`provider.go` + `backend.go`）**：
   - 注册 `laya_noul`（`AnswerProb`，支持单题 `Prob` 与并行多题 `Probs` 互斥）、`laya_choice`（`AnswerClass`）、`laya_score`（`AnswerScore`），锁定模型快照名（满足 `[NERV001]` 禁用浮动 `*-latest`）；
   - `PrepareJudge` 恒返回 `EndpointTrust = plugin.EndpointLocal`、`endpointHost = "local:laya"`，允许 `private` 目录数据零公网外泄送审；
2. **4 项 Laya 硬局限工程守卫（`guards.go`）**：
   - **短窗口防静默截断**：`max_input_tokens` 默认 `512`、硬上限 `1024`，单选项描述硬截断阈值 `<= 48` tokens；支持 `on_overflow = "truncate"`（UTF-8 安全截断，由 `PrepareSequence` 返回 `Truncated = true` 并在信封 `PromptTokens` 反映截断后计数）或 `"reject"`（返回有效 `JudgeOutcomeError` 信封），绝不静默丢弃尾文；
   - **中/日文温度校准**：支持配置 `temperature *float64`（缺省 `nil` 取 `1.0`，显式 `<= 0`/`NaN`/`Inf` 拒收），在 Softmax/Sigmoid 前对 `[MASK]` 原始 Logits 执行 `logit / T` 重校准，无缝对接 Stage 7 `shadow` 双跑与 `nerv replay` 离线卡阈值；
   - **选项基数门禁**：`max_options` 默认 `8`、硬上限 `16`，超限返回明确错误并提示拆为“先粗分、再细分”两级 `judge`；
   - **批处理上限守卫**：单次前向最多并行 `<= 32` 道独立 `noul` 题，超限返回有效 `JudgeOutcomeError` 信封；
3. **双构建后端（零权重单测 + 真实 CGo ONNX 生产后端）**：
   - `backend_ort.go`（`//go:build cgo && onnx`）：基于 `yalue/onnxruntime_go` 加载本地 FP16/FP32 `.onnx` 权重（mmBERT-base / ModernBERT-large），构造 `[MASK]` 完形填空序列执行单次前向矩阵运算并提取各选项 `[MASK]` 位置 Logits；
   - `backend.go`（默认纯 Go 构建，无 CGo 依赖）：内置确定性 `FixtureBackend`，使 CI 与 `go test ./...` 无需 650MB 权重文件或 `libonnxruntime` 动态库即可跑通完整 gRPC 子进程与 5 探针对抗验收。

- **绝对禁止事项**：
  - **严禁**在独立子模块 `plugins/nerv-provider-laya/` 中导入任何 `github.com/lonegunmanb/nerv/internal/...`（仅允许导入公共 SDK `pkg/plugin` 与 `pkg/plugin/rpc`）；
  - **严禁**将 `onnxruntime_go` 或任何 `import "C"` 引入主仓库 `go.mod`、`cmd/`、`internal/`、`pkg/` 或 `providers/`；
  - **严禁**在插件测试中下载 HuggingFace 权重或访问公网；
  - **严禁**在返回 `plugin.ProbAnswer`/`plugin.ClassAnswer`/`plugin.ScoreAnswer` 时输出 `NaN`/`Inf` 或破坏 `plugin.JudgeResultEnvelope.Validate()` 契约。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `plugins/nerv-provider-laya/go.mod` | — | 独立插件子模块（含 `replace github.com/lonegunmanb/nerv => ../..`，引用 `pkg/plugin`、`pkg/plugin/rpc` 与 `onnxruntime_go`） |
| Create | `plugins/nerv-provider-laya/go.sum` | — | 独立插件子模块依赖校验和 |
| Create | `plugins/nerv-provider-laya/provider.go` | `main` | `Config`、`Provider`（`laya_noul`/`laya_choice`/`laya_score` Schema 与 `plugin.JudgeProvider` 实现） |
| Create | `plugins/nerv-provider-laya/guards.go` | `main` | 4 项硬局限守卫（512/1024 token 预算、48 token 选项校验、选项基数、`<=32` 批处理与 `temperature` 缩放） |
| Create | `plugins/nerv-provider-laya/backend.go` | `main` | `InferenceBackend` 接口、`Evaluator`（Logits→`plugin.Answer` 三族映射）与纯 Go `FixtureBackend` |
| Create | `plugins/nerv-provider-laya/backend_ort.go` | `main` | `//go:build cgo && onnx` 真实 ONNX Runtime 会话、`[MASK]` 单次前向推理与 `Close()` 资源释放 |
| Create | `plugins/nerv-provider-laya/main.go` | `main` | 独立 `go-plugin` 子进程入口（`rpc.Serve(NewProvider())`） |
| Create | `plugins/nerv-provider-laya/laya_test.go` | `main` | 纯 Go 单元测试 + 真实 `goplugin.NewClient` 跨进程往返与 5 探针对抗矩阵 `TestLayaPlugin_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `provider.go`（Schema 与 `EndpointLocal` 契约）

- `Config`：
  ```go
  type Config struct {
      Model             string   `json:"model"`                         // 必填精确快照名（如 "laya-mmbert-base-v1"，禁用 *-latest）
      ModelPath         string   `json:"model_path,omitempty"`          // ORT 模式必填本地 .onnx 路径；fixture 模式可选
      TokenizerPath     string   `json:"tokenizer_path,omitempty"`
      Backend           string   `json:"backend,omitempty"`             // "onnx"（默认）| "fixture"（测试夹具）
      MaxInputTokens    int      `json:"max_input_tokens,omitempty"`    // 默认 512，硬上限 1024
      MaxOptionTokens   int      `json:"max_option_tokens,omitempty"`   // 默认 48，硬上限 48
      MaxOptions        int      `json:"max_options,omitempty"`         // 默认 8，硬上限 16
      OnOverflow        string   `json:"on_overflow,omitempty"`         // "truncate"（默认）| "reject"
      Temperature       *float64 `json:"temperature,omitempty"`         // nil 取默认 1.0；非 nil 必须 > 0 且有限（显式 0 拒收！）
      DefaultScoreScale []string `json:"default_score_scale,omitempty"` // 缺省 ["1","2","3","4","5"]
  }
  ```
- 精确 Schema 声明（100% 对齐 `providers/typesafe/provider.go` 且仅依赖 `pkg/plugin` + `cty`）：
  - `laya_noul`（`KindJudge`、`ExecutionPureNetworkIO`）：属性 `text`（必填 `cty.String`）、`criteria`（`cty.String`）、`questions`（`cty.Map(cty.String)`）、`model`（`cty.String`）；`OutputAnswers: {"answer": plugin.AnswerProb}`、`DynamicAnswerAttr: "questions"`、`DynamicAnswerKind: plugin.AnswerProb`；
  - `laya_choice`（`KindJudge`、`ExecutionPureNetworkIO`）：属性 `text`（必填 `cty.String`）、`options`（必填 `cty.List(cty.String)`）、`criteria`（`cty.String`）、`model`（`cty.String`）；`OutputAnswers: {"answer": plugin.AnswerClass}`；
  - `laya_score`（`KindJudge`、`ExecutionPureNetworkIO`）：属性 `text`（必填 `cty.String`）、`options`（可选 `cty.List(cty.String)` 覆盖量表档位）、`criteria`（`cty.String`）、`model`（`cty.String`）；`OutputAnswers: {"answer": plugin.AnswerScore}`；运行期优先使用 `req.Options`（非空时），否则回退 `Config.DefaultScoreScale`（默认 `["1","2","3","4","5"]`），零修改 `spi.JudgeRequest`！
  - `NewPoller` / `NewActionHandler` 明确返回不支持错误；`NewJudgeEvaluator` 校验 `Config`（含 `[NERV001]` 防浮动模型名与 `Temperature` 合法性）并恒返回 `(eval, plugin.EndpointLocal, "local:laya", nil)`。

### 3.2 `guards.go` 与 `backend.go`（4 项硬局限、三族 `plugin.Answer` 精准映射与数值安全）

- **单调稳定 Softmax / Sigmoid + `temperature` 校准**：
  - `CalibrateBinary(logitPos, logitNeg, temperature float64) (float64, error)`：减去最大值防 `math.Exp` 溢出，先除以 `T` 再算概率，拒绝 `NaN`/`Inf`；
    - 构造 `plugin.ProbAnswer` 严格遵守 `Prob` 与 `Probs` 互斥：`len(req.Questions) == 0` 时仅填 `Prob: &p`；`len(req.Questions) > 0` 时仅填 `Probs: map[string]float64{...}`；
  - `CalibrateChoice(labels []string, logits []float64, temperature float64) (plugin.ClassAnswer, error)`：稳定 Softmax 后确保所有概率 `>= 0` 且求和严格落在 `[1-1e-6, 1+1e-6]`，按**排序键确定性 argmax 破平局**设置 `TopLabel`（与 `providers/typesafe/evaluator.go` 一致）；
  - `CalibrateScore(scale []string, logits []float64, temperature float64) (plugin.ScoreAnswer, error)`：设置 `Kind: plugin.ScoreKindOrdinal`、`Distribution` 为校准后概率分布、`Value` 为加权期望分（优先解析档位数值，无法解析则按 1-based 序数索引计算）、`Confidence` 为 `max(probs)`（严格位于 `[0, 1]`，100% 满足 `ScoreAnswer.Validate()`）；
- **输入与选项守卫（Fail-Closed 返回有效错误信封）**：
  - `PrepareSequence(text string, options []string, cfg Config, counter TokenCounter) (PreparedSequence, error)`：校验 `len(options) <= cfg.MaxOptions`、每条 option token 数 `<= cfg.MaxOptionTokens`、总序列 `<= cfg.MaxInputTokens`；当 `OnOverflow == "truncate"` 时按 UTF-8 边界安全截断正文、设置 `PreparedSequence.Truncated = true` 并将截断后计数写入信封 `PromptTokens`；当运行期触发守卫拒收（`on_overflow="reject"`、选项超 `48` tokens、选项数超限、`len(req.Questions) > 32`）时返回合法 `(plugin.JudgeResultEnvelope{Outcome: plugin.JudgeOutcomeError, ObservedAt: now}, nil)`（与 `providers/typesafe/evaluator.go` 一致）；
- **双构建后端挂接**：
  - 在 `backend.go` 声明包级工厂变量 `var ortBackendFactory func(Config) (InferenceBackend, error)`，`backend_ort.go`（`//go:build cgo && onnx`）在 `init()` 中注册真实 ONNX Runtime 工厂；非 `onnx` 构建下请求 `backend: "onnx"` 时直接返回明确的 `ErrONNXBuildTagRequired`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零 650MB 权重依赖）

1. **`plugins/nerv-provider-laya/laya_test.go`（含 `TestLayaPlugin_Adversarial`）**：
   - **Probe 1（三题型数学不变量与 `plugin.JudgeResultEnvelope.Validate()` 全绿）**：覆盖 `laya_noul`（单题 `Prob` 与并行多题 `Probs` 互斥）、`laya_choice`（含确定性 argmax 破平局）、`laya_score`（含 `req.Options` 覆写量表与 `DefaultScoreScale` 回退 + `Confidence` ∈ `[0,1]`），断言输出经 `Validate()` 100% 通过、零 `NaN`/`Inf`、概率求和精确为 `1.0` 且 `EndpointTrust == plugin.EndpointLocal`；
   - **Probe 2（4 项硬局限守卫全触发）**：
     - 超 `512`/`1024` tokens 正文分别测试 `on_overflow="truncate"`（UTF-8 中文不断半字、`Truncated==true` 且 `PromptTokens <= MaxInputTokens`）与 `"reject"`（返回有效 `JudgeOutcomeError` 信封）；
     - 选项描述超 `48` tokens、选项数超 `8`/`16`、`questions` 数超 `32` 全部精准拦截；
   - **Probe 3（中/日文 `temperature` 校准单调性与显式 `0` 拒收）**：固定原始 Logits，对比 `T = 0.5`、`T = 1.0` 与 `T = 2.0` 断言最大类概率严格满足 `P(T=0.5) > P(T=1.0) > P(T=2.0)`；验证缺省 `nil` 默认 `1.0`，而显式 `"temperature": 0`、负数、`NaN`、`Inf` 均拒收；
   - **Probe 4（真实 `goplugin.NewClient` 跨进程 gRPC 往返 + `onnx` 构建标签 Fail-Closed）**：在插件模块内编译自身二进制，直接通过 `goplugin.NewClient`（配 `rpc.HandshakeConfig` + `rpc.PluginMap`）拉起 `nerv-provider-laya`（`backend: "fixture"`）获取 `*rpc.Client`（`plugin.JudgeProvider`）跑通 `PrepareJudge` → `EvaluateJudge` 端到端闭环（`pluginhost.Host` 集成验收留给 `069`）；在纯 Go 构建下请求 `backend: "onnx"` 断言返回 `ErrONNXBuildTagRequired`；
   - **Probe 5（主仓 `CGO_ENABLED=0` 隔离与门禁收口）**：验证 `plugins/nerv-provider-laya` 零 `nerv/internal/...` 导入、主仓 `go.mod` 零 `onnxruntime_go` / 零 `C` 导入，分别执行 `plugins/nerv-provider-laya` 下 `go test ./...` 与主仓 `go run ./scripts/check-go-quality.go` 全绿通过。
