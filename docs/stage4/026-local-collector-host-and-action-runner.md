# 分片 026：`internal/runtime/local` `LocalCollectorHost` 与 `LocalActionRunner`（纯网络执行保护）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.6 & §3.0、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md)、[../stage1/005-local-sqlite-and-cas-blobstore.md](../stage1/005-local-sqlite-and-cas-blobstore.md) 以及 [025-store-abstraction-and-sqlite-adapter.md](./025-store-abstraction-and-sqlite-adapter.md)。
> **前置依赖**：Stage 1（`002` `internal/protocol`/`internal/spi`、`005` `claimcheck.go`）、Stage 4（`025` `internal/store`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `internal/runtime/local` 中交付面向 Step 2–6 零 `nib` 本地模式的两个运行时 SPI 实现——**`LocalCollectorHost`**（实现 `spi.CollectorHost`）与 **`LocalActionRunner`**（实现 `spi.ActionRunner`），完全解耦底层数据库（仅依赖 `store.CursorStore` 接口，零 SQLite 硬编码！）：

1. **`LocalCollectorHost`（`collector_host.go`）**：
   - 仅允许 `spi.ExecutionPureNetworkIO` 采集器（含持续 HTTP/gRPC 轮询），对 `ExecutionComplexOffload` 立即经 `spi.RequireLocalSafe` 返回 `spi.ErrNibRequired`（Fail-Closed）；
   - 按 `CollectorSpec.ID` 槽位预占消除并发 `Start` TOCTOU 竞态与 `Close` 竞态（后台协程 `runCtx` 派生自 `context.Background()`，绝不被短命启动 `ctx` 误杀）；每轮拉取经 `store.CursorStore` 读写游标、`> 4096B` 载荷自动调用 `OffloadIfNeeded`、全批 `sink` 成功后才推进游标，遇错采用防溢出饱和指数退避与 `RetryAfter > 0` 调度。
2. **`LocalActionRunner`（`action_runner.go`）**：
   - 仅允许 `spi.ExecutionPureNetworkIO` 动作，对 `ExecutionComplexOffload` 立即返回 `spi.ErrNibRequired`（Fail-Closed）；
   - 为每次 `Execute`/`Reconcile` 施加有界上下文超时（默认 `10s`，上限 `30s`，构造期拒绝非法超时组合）；使用结构体键 `handlerKey{provider, actionType}` 杜绝分隔符碰撞；以有界 FIFO 淘汰的 `opRoute`（`MaxOpRoutes` + `BindOperation`/`UnbindOperation`）及结构化 `remoteRef` 前缀双层路由解决 `Reconcile` 跨冷重启寻址。

- **绝对禁止事项**：
  - **严禁**依赖 `*SQLiteStore` 具体类型（必须仅依赖 `store.CursorStore` 与 `spi.BlobStore` 接口）；
  - **严禁**在本分片实现具体 GitHub/`sofa` 业务逻辑（留给 `030`/`031`）或任何 Shell/子进程/容器执行能力；
  - **严禁**在持锁期间调用任何接受 `ctx` 的方法或 `<-entry.done` 等待（遵守 `tmgocheck` `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/local/collector_host.go` | `local` | `PollResult`、`PollFunc`、`PollFactory`、`CollectorHostOptions`、`NewLocalCollectorHost`、`LocalCollectorHost`（实现 `spi.CollectorHost`） |
| Create | `internal/runtime/local/action_runner.go` | `local` | `ActionHandler`、`ActionRunnerOptions`、`NewLocalActionRunner`、`LocalActionRunner`（实现 `spi.ActionRunner`、`BindOperation`/`UnbindOperation`） |
| Create | `internal/runtime/local/host_runner_test.go` | `local_test` | 轮询/游标/Claim-Check/退避/TOCTOU/关闭、Fail-Closed/超时/有界 `opRoute`/冷重启 `Reconcile` 与 5 探针对抗矩阵 `TestLocalHostRunner_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/local/collector_host.go`

- 哨兵错误：`ErrCollectorAlreadyRunning`、`ErrCollectorNotFound`、`ErrPollerNotRegistered`、`ErrAlreadyRegistered`、`ErrHostClosed`；
- 内部结构体键：`type pollerKey struct { provider, signalType string }`（消除 `("a.b","c")` vs `("a","b.c")` 碰撞）；
- 核心回调、选项与构造器（零全局状态）：
  ```go
  type PollResult struct {
      Events     []protocol.EventEnvelope
      NextCursor string        // 空串表示保持原游标不覆盖
      RetryAfter time.Duration // 仅 > 0 时生效（<= 0 忽略）
  }

  type PollFunc func(ctx context.Context, cursor string) (PollResult, error)
  type PollFactory func(spec spi.CollectorSpec) (PollFunc, error)

  type CollectorHostOptions struct {
      Cursors         store.CursorStore // 必填
      Blobs           spi.BlobStore     // 可选；<=4096B 不触碰，>4096B 时由 OffloadIfNeeded fail-closed
      DefaultInterval time.Duration     // PollInterval==0 时兜底，默认 5s
      BaseBackoff     time.Duration     // 默认 min(200ms, MaxBackoff)
      MaxBackoff      time.Duration     // 默认 30s
      Now             func() time.Time  // 可注入测试时钟，nil 回退 time.Now
  }

  func NewLocalCollectorHost(opts CollectorHostOptions) (*LocalCollectorHost, error)
  ```
  - 构造校验：拒绝 `opts.Cursors == nil`、任何负时长、以及显式 `opts.BaseBackoff > opts.MaxBackoff`（先归一 `MaxBackoff = 30s` if `0`，再 `BaseBackoff = min(200ms, MaxBackoff)` if `0`）。
- 编译期断言：`var _ spi.CollectorHost = (*LocalCollectorHost)(nil)`，`Kind()` 返回 `"local"`；
- `RegisterPoller(provider, signalType string, factory PollFactory) error`：校验非空白与 `factory != nil`，按 `pollerKey{provider, signalType}` 注册，重复注册返回 `ErrAlreadyRegistered`；
- `Start(ctx, spec, sink) error`（消除 TOCTOU 与 `Close` 竞态）：
  1. 锁外校验 `ctx.Err()`、`spec.Validate()`、`sink != nil`、`spi.RequireLocalSafe(spec.Execution)`（失败直接返回 `spi.ErrNibRequired`）；
  2. 锁内检查 `!h.closed`（已关返回 `ErrHostClosed`）、查 `pollers[pollerKey{spec.Provider, spec.SignalType}]`（未注册返回 `ErrPollerNotRegistered`）、检查 `spec.ID` 不在 `active` 且不在 `starting`（否则返回 `ErrCollectorAlreadyRunning`），**并在锁内预占 `starting[spec.ID] = struct{}{}`**；
  3. 锁外调用 `pollFn, err := factory(spec)`；若 `err != nil || pollFn == nil`（`pollFn == nil` 视为错误），加锁清理 `delete(h.starting, spec.ID)` 并返回错误；
  4. 再次加锁：清理 `delete(h.starting, spec.ID)`，复检 `!h.closed`（若期间已 `Close` 返回 `ErrHostClosed` 绝不启动协程），创建派生自 `context.Background()` 的 `runCtx, cancel := context.WithCancel(context.Background())` 与 `done := make(chan struct{})`，写入 `h.active[spec.ID]`，解锁后启动轮询协程。
- **轮询单步原子语义与防溢出饱和退避**：
  1. `cursor, _, err := h.cursors.LoadCursor(runCtx, spec.ID)`；
  2. `res, err := pollFn(runCtx, cursor)`；
  3. 依次对 `res.Events`：写入审计时间 `ev.IngestedAt = h.now().UTC()`（绝不改 `ObservedAt`/`OccurredAt`）→ `OffloadIfNeeded(runCtx, h.blobs, &ev)` → `ev.Validate()` → `sink(runCtx, ev)`；**任一步失败立即中止本批，严禁推进游标！**
  4. 全批投递成功后，若 `res.NextCursor != "" && res.NextCursor != cursor`，调用 `h.cursors.SaveCursor(runCtx, spec.ID, res.NextCursor)`；
  5. **全流程含 `SaveCursor` 均无错**才重置 `failures = 0`，下轮等待 `max(interval, res.RetryAfter)`（仅当 `res.RetryAfter > 0` 覆盖）；任意步骤出错则 `failures++`，采用**饱和倍增**（`if backoff > maxBackoff/2 { backoff = maxBackoff } else { backoff *= 2 }`，零 `int64` 位移溢出！）计算 `wait := max(backoff, max(0, res.RetryAfter))`；用 `time.NewTimer(wait)` + `select { case <-runCtx.Done(): ... case <-timer.C: ... }` 并在退出时 `timer.Stop()`。
- `Stop(ctx, collectorID) error`：锁内取出并删除 `active[collectorID]`（不存在返回 `ErrCollectorNotFound`），**解锁后** `entry.cancel()` 并 `select { case <-entry.done: return nil case <-ctx.Done(): return ctx.Err() }`；
- `Close(ctx) error`：锁内置 `h.closed = true` 并摘出全部 `active` 条目（幂等：已关直接返回 `nil`），**解锁后**先对全部条目调用 `cancel()`，再逐一等待 `<-entry.done`（尊重 `ctx.Done()`）。

### 3.2 `internal/runtime/local/action_runner.go`

- 哨兵错误：`ErrHandlerNotRegistered`、`ErrTimeoutExceeded`；
- 内部结构体键：`type handlerKey struct { provider, actionType string }`；
- 核心接口、选项与构造器：
  ```go
  type ActionHandler interface {
      Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error)
      Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error)
  }

  type ActionRunnerOptions struct {
      DefaultTimeout time.Duration // req.Timeout==0 时使用，默认 min(10s, MaxTimeout)
      MaxTimeout     time.Duration // 单次调用硬上限，默认 30s（>MaxTimeout 拒绝返回 ErrTimeoutExceeded）
      MaxOpRoutes    int           // opRoute 有界容量，默认 4096（FIFO 淘汰，防长跑内存泄漏）
  }

  func NewLocalActionRunner(opts ActionRunnerOptions) (*LocalActionRunner, error)
  ```
  - 构造校验：拒绝 `DefaultTimeout < 0`、`MaxTimeout < 0`、`MaxOpRoutes < 0` 与显式 `DefaultTimeout > MaxTimeout`；归一 `MaxTimeout = 30s`（若 `0`）、`DefaultTimeout = min(10s, MaxTimeout)`（若 `0`）、`MaxOpRoutes = 4096`（若 `0`）。
- 编译期断言：`var _ spi.ActionRunner = (*LocalActionRunner)(nil)`，`Kind()` 返回 `"local"`；
- `RegisterHandler(provider, actionType string, h ActionHandler) error`：校验非空白与 `h != nil`，按 `handlerKey{provider, actionType}` 注册，重复注册返回 `ErrAlreadyRegistered`；
- `BindOperation(operationID, provider, actionType string) error`：校验三参数均非空白（允许在 `RegisterHandler` 之前预绑定，供 `027` `Engine` 冷重启恢复），写入有界 FIFO `opRoute`（超 `MaxOpRoutes` 淘汰最旧项）；
- `UnbindOperation(operationID string)`：释放已结案操作路由；
- `Execute(ctx, req) (spi.ActionReceipt, error)`：
  1. 锁外校验 `ctx.Err()`、`req.Validate()`、`spi.RequireLocalSafe(req.Execution)`（失败返回 `spi.ErrNibRequired`）；
  2. 计算 `timeout`：`0 -> DefaultTimeout`，`> MaxTimeout -> ErrTimeoutExceeded`；
  3. 锁内查找 `handlers[handlerKey{req.Provider, req.ActionType}]`（未注册直接解锁返回 `ErrHandlerNotRegistered`，**不污染 `opRoute`**），命中后记录 `opRoute[req.Causal.OperationID]`（受 `MaxOpRoutes` 约束）并**立即解锁**；
  4. `callCtx, cancel := context.WithTimeout(ctx, timeout); defer cancel()`，调用 `handler.Execute(callCtx, req)`。
- `Reconcile(ctx, operationID, remoteRef) (spi.ActionReceipt, error)`：
  1. 锁外校验 `ctx.Err()` 与 `strings.TrimSpace(operationID) != ""`；
  2. 锁内优先查 `opRoute[operationID]`（**即使 `remoteRef == ""` 也直接命中！**）；未命中时解析 `remoteRef` 的 `"<provider>.<actionType>:<id>"` 前缀——要求 `provider`、`actionType` 与 `<id>` 均非空白（拦截 `"github.action:"`、`":123"`、`".action:123"`），再查 `handlers[key]`；仍未命中返回 `ErrHandlerNotRegistered`；
  3. **解锁后**以 `DefaultTimeout` 调用 `handler.Reconcile(callCtx, operationID, remoteRef)`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/local/host_runner_test.go`（含核心单测与 `TestLocalHostRunner_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（同级并发与生命周期干扰）**：
   - 两协程并发 `Start` 同 `spec.ID`（阻塞 `factory`）→ 仅 1 个成功、另 1 个返回 `ErrCollectorAlreadyRunning`，零孤儿协程泄漏；
   - `Close` 后 `Start` 返回 `ErrHostClosed`、重复 `Close` 幂等返回 `nil`、`Stop` 遇已关闭/移除 ID 返回 `ErrCollectorNotFound`；验证取消 `Start`'s `ctx` 不杀死已启动采集器。
2. **Probe 2（键隔离与有界内存）**：
   - 验证 `("a.b", "c")` 与 `("a", "b.c")` 在 `RegisterPoller`/`RegisterHandler` 中互不碰撞，重复注册返回 `ErrAlreadyRegistered`；
   - 验证 `MaxOpRoutes = 2` 时写入第 3 个 `OperationID` 按 FIFO 淘汰第 1 个，`UnbindOperation` 立即释放。
3. **Probe 3（精准边界与构造门禁）**：
   - 构造器拒绝 `Cursors == nil`、`DefaultTimeout > MaxTimeout`、`BaseBackoff > MaxBackoff` 与负时长；
   - `RetryAfter < 0` 被忽略不触发 0ms 空转；`Blobs == nil` 时 `<= 4096B` 成功、`> 4096B` fail-closed 且游标不推进；
   - `ExecutionComplexOffload` 立即返回 `spi.ErrNibRequired`；`req.Timeout > MaxTimeout` 返回 `ErrTimeoutExceeded`；`Reconcile` 在 `remoteRef == ""`（命中 `opRoute` 成功 / 未命中报错）与畸形 `remoteRef`（`"github.action:"`、`":123"`）下精确判定。
4. **Probe 4（故障回滚与零脏态）**：
   - `factory` 返回错误或 `(nil, nil)` 后清理 `starting` 槽位允许后续重试 `Start`；
   - `sink` 或 `SaveCursor` 失败触发退避且不重置 `failures`、不推进游标；未注册 handler 的 `Execute` 绝不污染 `opRoute`。
5. **Probe 5（真实存储/冷重启恢复与全局门禁）**：
   - 基于 `store.NewMemStore()`（证明零 SQLite 耦合！）+ `LocalCASBlobStore` 跑通 `5000B` Claim-Check 卸载与游标冷重启续跑；新建空 `LocalActionRunner` 验证 `BindOperation` 与 `remoteRef` 前缀冷重启 `Reconcile` 路由；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`/`deadcode`/`depguard` 与 `-race` 全部 `< 30s` 全绿通过。
