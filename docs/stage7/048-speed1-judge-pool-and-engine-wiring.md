# 分片 048：Speed 1 锁外异步 `JudgePool` 与 `Engine` 概率分诊接线

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §3.2 & §5.1、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md) 以及 [047-judge-answer-protocol-and-constitution-egress.md](./047-judge-answer-protocol-and-constitution-egress.md)。
> **前置依赖**：Stage 4（`027` `internal/runtime/engine`）、Stage 6（`038` `store.DirectoryStore`）、Stage 7（`047` `protocol/judge.go`、`spi/judge.go`、`policy/constitution.go`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片落地 Three-Speed 隔离中的 **Speed 1 锁外异步概率评估池（`internal/runtime/judgepool`）** 与 **`Engine` 概率分诊接线（`internal/runtime/engine/judge_wire.go`）**（100% 数据库无关、零 `nib` 导入、零 TLA+ 变更、100% 向后兼容 `JudgePool == nil` 的 Stage 4–6 测试）：

1. **Speed 1 锁外异步评估池（`internal/runtime/judgepool/pool.go`）**：
   - 有界并发信号量（`MaxConcurrency`，默认 `8`，拒绝 `<= 0`）+ 有界 FIFO 内存去重缓存（`CacheSize`，默认 `1024`，仅缓存 `JudgeOutcomeAnswered`，绝不缓存 `Timeout`/`Error`/`Stale`/`Abstain`！）；
   - **前置三道安全门禁（全在锁外执行！）**：
     1. `policy.EvaluateEgress` 出境与脱敏门禁：拒绝时**零调用 `JudgeEvaluator.Evaluate`**，直接返回 `JudgeOutcomeAbstain`（附拒绝原因）；放行时将脱敏截断后的 `RedactedPayload` 写入 `req.Text`；
     2. `spi.RequireLocalSafe` 零 `nib` 门禁：非 `nib` 评估器收到 `ExecutionComplexOffload` 时**零调用 `Evaluate`**，直接返回 `JudgeOutcomeError`；
     3. **双检过期拦截（`StaleCheck`）**：在调用 `Evaluate` 前、后各检查一次 `StaleCheck()`；任一次命中（例如单元已撤权、`AuthzEpoch` 递增或同 `(unitID, judgeAddr, resourceKey)` 已有更新事件覆盖）即丢弃结果并返回 `JudgeOutcomeStale`（`Answer == nil`）；
   - 严格超时与异常归一化：`context.DeadlineExceeded` → `JudgeOutcomeTimeout`，`Evaluate` 报错或返回未通过 `env.Validate()` 的畸形信封 → `JudgeOutcomeError`（`Answer == nil`）。
2. **`Engine` Speed 1 接线、`replay/eval.go` 增量绑定与安全刹车回流（`internal/replay/eval.go`、`internal/runtime/engine/judge_wire.go`）**：
   - `EngineConfig` 向后兼容增量添加可选 `JudgePool *judgepool.Pool`、`EgressPolicy policy.EgressPolicy` 与 `JudgeResolver func(unitID, judgeAddr, provider, judgeType string) (JudgeBinding, bool)`；
   - 在 `internal/replay/eval.go` 增量添加 `EvalContext.JudgeAnswers map[string]any`（绑定至 `hclCtx.Variables["judge"]`）及 `compiledJudge`（`EvalJudgeWhen`/`EvalJudgeAttrs`），并在 `engine.go` 的 `eventMatchesOn` 扩展匹配 `ev.SignalType == "judge"`；
   - `IngestEvent` 命中 `judge` 节点且 `EvalJudgeWhen` 为真时，在锁外异步派发至 `JudgePool`（受 `e.bgWG` 托管，支持 `Stop(ctx)` 优雅取消排空与 `WaitJudgeIdle(ctx)` 同时等待评估与 `onDone` 落盘/回流排空）；
   - 评估完成后持久化紧凑 `JudgeTelemetryRecord` 至 `Store.StateManager("judge_result", encodeActorID(unitID, judgeAddr, resourceKey))`（`Set` + `Save(ctx)`），并严格按五态回流下游（保留触发 `SelfEvent` 与 `SelfResult`）：
     - `JudgeOutcomeStale`：**静默丢弃**（绝不派发 `.completed`）；
     - `JudgeOutcomeAnswered`：经 `env.Answer.EvalValue()` 投影至 `judge.<type>.<name>.answer`，派发 `judge.<type>.<name>.completed` 驱动下游 `gate`/`reflex`；
     - `JudgeOutcomeAbstain` / `JudgeOutcomeTimeout` / `JudgeOutcomeError`：对 `JudgeKindChoice` 仅注入无 `class`/`prob` 的空结果对象 `map[string]any{"outcome": string(env.Outcome)}` 派发 `.completed`（使 `functions.go` 的 `match_answer` 确定性命中 `cases["uncertain"]` 触发安全刹车！）；对 `JudgeKindNoul`/`JudgeKindScore` 绝不伪造数值，不派发 `.completed`！

- **绝对禁止事项**：
  - **严禁**在任何 `sync.Mutex` 持锁期间调用 `JudgeEvaluator.Evaluate`、`Store`、`wg.Wait()` 或任何带 `ctx` 的方法（100% 通过 `tmgocheck` `no_ctx_call_under_lock`！）；
  - **严禁**将 `JudgeOutcomeAbstain`/`Timeout`/`Error`/`Stale` 伪装成高置信度答案或写入去重缓存；
  - **严禁**在 `internal/runtime/judgepool/` 或 `internal/runtime/engine/` 中导入 `internal/authz`、`internal/server`、SQLite 或 `nib`（严格遵守 `041` Probe 5 低耦合红线！）。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/judgepool/pool.go` | `judgepool` | `ErrPoolClosed`、`PoolConfig`、`JudgeJob`、`Pool`（并发信号量、FIFO 去重缓存、`EvaluateEgress`、双检 `StaleCheck` 与无竞态 `Submit`/`Close`） |
| Create | `internal/runtime/judgepool/pool_test.go` | `judgepool_test` | 并发上限、超时、缓存隔离、出境阻断、`StaleCheck` 双检、`Submit`-after-`Close` 与 5 探针对抗矩阵 `TestJudgePool_Adversarial` |
| Modify | `internal/replay/eval.go` | `replay` | 增量添加 `EvalContext.JudgeAnswers`（绑定 `judge` 变量）与 `compiledJudge`（`EvalJudgeWhen`/`EvalJudgeAttrs`） |
| Modify | `internal/runtime/engine/engine.go` | `engine` | `EngineConfig` 增量 `JudgePool`/`EgressPolicy`/`JudgeResolver`，扩展 `eventMatchesOn` 支持 `judge` 并在 `IngestEvent`/`Stop` 接线 |
| Create | `internal/runtime/engine/judge_wire.go` | `engine` | `JudgeBinding`、`JudgeTelemetryRecord`、零 `authz` 目录隐私解析、`dispatchJudges`、五态安全刹车回流与 `WaitJudgeIdle(ctx)` |
| Create | `internal/runtime/engine/judge_wire_test.go` | `engine_test` | 基于 `MemStore` + `FakeJudgeEvaluator` 的 `Choice` 安全刹车、`Noul` 多假设、`Stale` 丢弃与隐私阻断联调测试 |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/judgepool/pool.go`

- 冻结配置与作业结构：
  ```go
  type PoolConfig struct {
      MaxConcurrency int                // 默认 8，<= 0 报错
      DefaultTimeout time.Duration      // 默认 30s，<= 0 取默认
      CacheSize      int                // 默认 1024，< 0 报错，0 表示禁用缓存
      Now            func() time.Time   // nil 回退 time.Now
  }

  type JudgeJob struct {
      UnitID        string
      JudgeAddr     string
      ResourceKey   string
      Request       spi.JudgeRequest
      Evaluator     spi.JudgeEvaluator
      EgressPolicy  policy.EgressPolicy
      EgressRequest policy.EgressRequest // DirPath, EffectiveVisibility, HasVaultFence, EndpointTrust, EndpointHost
      StaleCheck    func() bool          // 可选；调用前与返回后各检查一次
  }
  ```
- **精确执行管线（`EvaluateSync(ctx, job) protocol.JudgeResultEnvelope`）**：
  1. 校验 `job.Evaluator != nil` 与 `job.Request.Validate()`（失败返回 `JudgeOutcomeError`）；
  2. 前置检查 `job.StaleCheck != nil && job.StaleCheck()` → 命中直接返回 `JudgeOutcomeStale`（零调用 `Evaluate`）；
  3. 零 `nib` 检查：`job.Evaluator.Kind() != "nib" && spi.RequireLocalSafe(job.Request.Execution) != nil` → 返回 `JudgeOutcomeError`；
  4. **Constitution 出境门禁**：构造 `egReq := job.EgressRequest; egReq.Payload = job.Request.Text`，调用 `policy.EvaluateEgress(job.EgressPolicy, egReq)`：
     - 若 `err != nil || !dec.Allowed` → 返回 `JudgeOutcomeAbstain`（`ErrorMessage: dec.Reason`，零调用 `Evaluate`！）；
     - 否则 `req.Text = dec.RedactedPayload`；
  5. **去重缓存查询**（锁内零 I/O）：对 `(unitID, judgeAddr, req.Provider, req.JudgeType, req.Model, req.Kind, req.Text, req.Criteria, sortedOptions, sortedQuestions)` 使用**规范 JSON（或长度前缀）编码**后计算 SHA-256 作为 `cacheKey`（杜绝 `Text` 含 `|` 导致跨字段哈希碰撞！）；命中直接返回 `cached.Clone()`（命中后仍再跑一次 `StaleCheck`，防命中旧缓存却已撤权！）；
  6. **占槽与锁外执行**：在 `select` 中同时监听 `ctx.Done()` 与 `p.poolCtx.Done()` 获取 `p.sem`；基于两者派生 `evalCtx, cancel := context.WithTimeout(mergedCtx, effectiveTimeout); defer cancel()` 调用 `env, err := job.Evaluator.Evaluate(evalCtx, req)`；
  7. **返回后二次 `StaleCheck` 与结果归一化**：
     - 先查 `job.StaleCheck != nil && job.StaleCheck()` → 立即丢弃 `env` 返回 `JudgeOutcomeStale`（`Answer == nil`）；
     - `errors.Is(err, context.DeadlineExceeded) || errors.Is(evalCtx.Err(), context.DeadlineExceeded)` → 返回 `JudgeOutcomeTimeout`；
     - `err != nil || env.Validate() != nil` → 返回 `JudgeOutcomeError`（`Answer == nil`）；
     - 仅当 `env.Outcome == protocol.JudgeOutcomeAnswered` 时写入有界 FIFO 缓存（存 `env.Clone()`），返回 `env.Clone()`。
- **无竞态准入与优雅关闭（`ErrPoolClosed`、`Submit`、`Close`）**：
  - `Pool` 以短锁 `mu sync.Mutex` 保护 `closed bool` 与 `wg.Add(1)`：
    - `Submit(ctx, job, onDone)`：加锁 → 若 `closed` 解锁返回 `ErrPoolClosed` → 否则 `wg.Add(1)`、解锁、派生 goroutine（`defer wg.Done()`，且保护 `onDone != nil`）；
    - `Close(ctx)`：幂等；加锁置 `closed = true` 并取出 `cancel := p.poolCancel` 后**立即解锁** → 调用 `cancel()` → 经独立等待通道 `select { case <-done: return nil; case <-ctx.Done(): return ctx.Err() }` 等待 `wg.Wait()`（锁内零等待/零 `ctx`！）。

### 3.2 `internal/runtime/engine/judge_wire.go`

- 冻结解析绑定结构与 `EngineConfig` 钩子：
  ```go
  type JudgeBinding struct {
      Evaluator     spi.JudgeEvaluator
      Kind          spi.JudgeKind // 可选；为空时按 judgeType 后缀 (_noul/_choice/_score) 推导
      EndpointTrust policy.EndpointTrust
      EndpointHost  string
  }
  // EngineConfig 增量：
  // JudgeResolver func(unitID, judgeAddr, provider, judgeType string) (JudgeBinding, bool)
  ```
  当 `JudgePool != nil` 但 `JudgeResolver == nil` 或返回 `ok == false` 时 Fail-Closed：记录 `JudgeOutcomeError` 遥测并遵循五态回流规则（`JudgeKindChoice` 下发不确定安全刹车对象，绝不静默挂死！）；
- 每 `(unitID, judgeAddr, resourceKey)` 维护单调递增 `judgeSeq uint64`（短锁读写），派发 `JudgeJob` 时先求值 `EvalJudgeWhen`（为 `false` 跳过）与 `EvalJudgeAttrs`，捕获 `capturedEpoch := unit.AuthzEpoch` 与 `capturedSeq := seq`，构造 `StaleCheck`：返回 `!e.isUnitActiveWithEpoch(unitID, capturedEpoch) || e.currentJudgeSeq(key) != capturedSeq`；
- **零 `internal/authz` 导入的目录隐私解析**：在 `judge_wire.go` 内置局部只读辅助函数（仅依赖 `store.NormalizeDirPath` + `e.cfg.Store.GetDirectory(ctx, ancestor)` 逐级回溯祖先）：
  - 兼容 Stage 4–6 旧夹具：`DirPath == ""` 视作 `"/"`；根 `"/"` 未建时回退 `unit.Visibility`（空取 `VisibilityPublic`）与 `HasVaultFence: false`；
  - 任何 `GetDirectory` 报错或非根目录缺失均 **Fail-Closed** 为 `VisibilityPrivate` + `HasVaultFence: true`；
- 完成后持久化 `JudgeTelemetryRecord { OperationID, Model, Outcome, LatencyMS, PromptTokens, CompletionTokens, CostUSD, ErrorMessage, ObservedAt }` 至 `Store.StateManager("judge_result", encodeActorID(unitID, judgeAddr, resourceKey))`（`Set` + `Save(ctx)`），并由 `WaitJudgeIdle(ctx)` 等待全部在途 `JudgePool` 任务及其 `onDone`（落盘 + 下游排空）彻底完成；
- 下游回流（经 `eventMatchesOn` 匹配 `judge.<type>.<name>.completed`，同时保留触发 `SelfEvent` 与 `SelfResult`）：
  - `JudgeOutcomeStale`：仅记遥测、零下游触发；
  - `JudgeOutcomeAnswered`：将 `env.Answer.EvalValue()` 写入 `EvalContext.JudgeAnswers[judgeAddr]`，派发 `judge.<type>.<name>.completed`；
  - `JudgeOutcomeAbstain`/`Timeout`/`Error`：`JudgeKindChoice` 注入 `map[string]any{"outcome": string(env.Outcome)}` 并派发 `.completed`（使 `match_answer` 精准落入 `cases["uncertain"]` 走人工分诊刹车）；`JudgeKindNoul`/`Score` 绝不派发伪造数值。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/runtime/judgepool/pool_test.go`（Probe 1–3）**：
   - **Probe 1（并发限流、超时、非 `Answered` 不入缓存与 `Submit`-after-`Close`）**：`MaxConcurrency = 2` 并发提交 6 个慢任务，原子计数器断言峰值并发 `<= 2`；超时返回 `JudgeOutcomeTimeout`（`Answer == nil`）；验证 `Timeout`/`Error`/`Abstain` 不入缓存（同输入第二次仍调用 `Evaluate`），而 `Answered` 命中缓存且 `Clone()` 隔离；`Close(ctx)` 后调用 `Submit` 返回 `ErrPoolClosed` 零 panic；
   - **Probe 2（`Constitution` 出境阻断、脱敏前置与零 `nib` `ExecutionComplexOffload` 拦截）**：`HasVaultFence: true` 发往 `EndpointExternalCloud` 返回 `JudgeOutcomeAbstain` 且 `FakeEvaluator` 调用数 `== 0`；放行载荷含 `ghp_...` 时断言 `FakeEvaluator` 收到的 `req.Text` 已脱敏为 `[REDACTED]`；非 `nib` 评估器收到 `ExecutionComplexOffload` 返回 `JudgeOutcomeError` 且 `Evaluate` 调用数 `== 0`；
   - **Probe 3（双检 `StaleCheck` 与畸形信封 Fail-Closed）**：在 `Evaluate` 阻塞期间翻转 `StaleCheck` 为 `true` → 即使 `Evaluate` 返回高置信度 `Answered`，`Pool` 仍丢弃答案返回 `JudgeOutcomeStale`（`Answer == nil`）且不入缓存；`Evaluate` 返回 `NaN` 概率时归一化为 `JudgeOutcomeError`。
2. **`internal/runtime/engine/judge_wire_test.go`（Probe 4 & 5）**：
   - **Probe 4（`Choice` 低置信度/拒判安全刹车、`Noul`/`Score` 不伪造回流、隐私目录拦截与 `Stale` 丢弃）**：
     - 挂载 `FakeJudgeEvaluator` 至真实 `Engine` + `MemStore`：验证 `Choice` 返回 `0.48 < 0.70` 或 `JudgeOutcomeAbstain` 均经 `match_answer` 精准命中 `needs_human` 安全刹车 `reflex`（零高置信度动作！）；验证 `JudgeKindNoul`/`JudgeKindScore` 遇 `JudgeOutcomeError`/`Abstain` 不派发 `.completed`；
     - 验证位于 `private`/`VaultFence` 目录下的单元发往 `EndpointExternalCloud` 被 `Engine` 目录隐私检查阻断（`FakeEvaluator` 调用数 `== 0`）；
     - 快速连发同一 `ResourceKey` 的 2 条事件，旧慢评估返回后命中 `StaleCheck` 被静默丢弃、绝不覆盖新结果；验证 `JudgeTelemetryRecord` 落盘 `Store`；
   - **Probe 5（优雅停机排空、零 `authz`/SQLite/`nib` 红线与全局质检收口）**：
     - `Engine.Stop(ctx)` 在存在阻塞 `judge` 任务时于 `< 1s` 内干净取消退出零 goroutine 泄漏；
     - 断言 `internal/runtime/engine` 与 `internal/runtime/judgepool` 非测试源码零导入 `internal/authz`/`internal/server`/`modernc.org/sqlite`/`nib`；
     - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、零 SQLite 导入、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
