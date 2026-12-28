# 分片 004：`internal/relay` 每键有序接力总线、单飞唤醒合并与自调用防死锁

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[002-hookspurity-protocol-and-spi.md](./002-hookspurity-protocol-and-spi.md) 与 [003-actorspec-and-actorrt-memharness.md](./003-actorspec-and-actorrt-memharness.md)。
> **前置依赖**：分片 `002`（`internal/protocol`）、`003`（`internal/actorrt`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=4, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片独立交付 100% 纯 Go 标准库（+ `internal/protocol`）的跨 Actor 异步发件箱接力总线与唤醒合并器 `internal/relay`（零外部进程依赖、零第三方依赖、纯 Tier 1 `-race` 高并发测试闭环）：

1. **`ActorInvoker` 与 `NewTurnLockedInvoker`**：在 `context.Context` 中维护不可变调用链 `(actorType, actorID)` 栈，一旦检测到同步自调用（`A -> A`）或环路重入（`A -> B -> A`），立即返回 `ErrReentrantTurnDeadlock`，在单测期 100% 截获违背异步 `WakeSelf`/`Emit` 铁律的死锁隐患。
2. **`RelayBus`**：接收 `protocol.OutboxEnvelope`，带 `StepRPCTimeout` 调用目标 Actor 方法，通过 `protocol.ClassifyAckVerdict` 分类毒丸 vs 过期 Epoch vs 可重试故障，并以 `AckRPCTimeout` 回调发送方 Actor（`SourceActorType`/`SourceActorID`）的 `AckOutbox`（携带 `{Seq, Verdict}` JSON 载荷）。
3. **`WakeCoalescer` 与 `InMemoryBus`**：实现 `protocol.Publisher`；对 Outbox 按 `(TargetActorType, TargetActorID)` 独立串行 worker 保序投递（脱离调用方 `ctx` 以避免 `heldTurnsKey` 误触发自调用死锁）；对 `WakeEnvelope` 按 `(TargetActorType, TargetActorID, TargetMethod)` 单飞合并（运行期间新到达的唤醒合并置 `pending = true`，绝不无限堆协程），并提供并发安全、幂等且可排空的 `Close()` 优雅停机。

- **绝对禁止事项**：
  - **严禁**引入任何第三方 Go 依赖或 `nib`；
  - **严禁**在持有 `sync.Mutex` 期间调用任何接受 `ctx` 的方法（遵守 `tmgocheck` `no_ctx_call_under_lock`）；
  - **严禁**在 `for` 循环体内直接 `defer cancel()`（遵守 `gocritic` `deferInLoop`，必须抽离单次调用辅助方法）；
  - **严禁**修改 `002`/`003` 已有源码或创建顶层 `cmd/`。

---

## 2. 精确文件清单（共 5 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/relay/invoker.go` | `relay` | `ActorInvoker`、`ErrReentrantTurnDeadlock`、`ErrNilInvoker`、`EnterTurnFunc` 与 `NewTurnLockedInvoker` |
| Create | `internal/relay/bus.go` | `relay` | 超时/方法常量、`AckOutboxRequest`、`BusOptions`、`NewRelayBus` 与 `RelayBus.HandleOutbox` |
| Create | `internal/relay/wake.go` | `relay` | 单飞合并唤醒状态机 `WakeCoalescer`（`Trigger` + `Close`，原子关闭与 `invokeOnce` 防 `deferInLoop`） |
| Create | `internal/relay/inmem.go` | `relay` | `InMemoryBus`（实现 `protocol.Publisher`，每目标键串行 Outbox worker + `WakeCoalescer` + `Close()`） |
| Create | `internal/relay/relay_test.go` | `relay_test` | 保序接力、单飞合并、并发关闭 `-race`、重入死锁与 5 探针对抗矩阵 `TestRelay_Adversarial` |

---

## 3. 保姆级实现细则（跨分片冻结签名）

### 3.1 `internal/relay/invoker.go`

```go
package relay

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

var (
	ErrReentrantTurnDeadlock = errors.New("relay: synchronous re-entrant actor turn deadlock detected")
	ErrNilInvoker            = errors.New("relay: nil actor invoker")
)

type ActorInvoker interface {
	InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error)
}

type EnterTurnFunc func(ctx context.Context, actorType, actorID string) (context.Context, func())

func NewTurnLockedInvoker(base ActorInvoker) (ActorInvoker, EnterTurnFunc)
```

- 实现要点：
  - 使用私有键 `type heldTurnsKey struct{}` 在 `ctx` 中存放不可变切片 `[]string`，键编码采用防碰撞长度前缀 `fmt.Sprintf("%d:%s|%s", len(actorType), actorType, actorID)`（防止 `("a/b","c")` 与 `("a","b/c")` 碰撞 — Probe 2）；
  - `EnterTurnFunc(ctx, actorType, actorID)`：若 `key` 尚未在 `held` 中，则将 `append(slices.Clone(held), key)` 注入子 `ctx`（已存在则去重保持原列表），返回 `(childCtx, func(){})`；
  - `InvokeActor(ctx, actorType, actorID, method, jsonPayload)`：
    1. 若 `base == nil` 返回 `nil, ErrNilInvoker`；
    2. 若 `slices.Contains(held, targetKey)` 返回 `nil, fmt.Errorf("%w: chain %v -> %s.%s", ErrReentrantTurnDeadlock, held, targetKey, method)`；
    3. 否则将 `targetKey` 追加到克隆后的新切片 `nextHeld := append(slices.Clone(held), targetKey)` 注入 `nextCtx`，委托调用 `base.InvokeActor(nextCtx, actorType, actorID, method, jsonPayload)`。

### 3.2 `internal/relay/bus.go`

- 常量与类型：
  - `DefaultStepRPCTimeout = 30 * time.Second`、`DefaultAckRPCTimeout = 5 * time.Second`、`DefaultWakeDelay = 10 * time.Millisecond`、`DefaultQueueCapacity = 64`、`AckOutboxMethod = "AckOutbox"`；
  - `type AckOutboxRequest struct { Seq uint64 `json:"seq"`; Verdict protocol.AckVerdict `json:"verdict"` }`；
  - `type BusOptions struct { StepRPCTimeout time.Duration; AckRPCTimeout time.Duration; WakeDelay time.Duration; DisableWakeWait bool; QueueCapacity int }`；
  - `func NewRelayBus(invoker ActorInvoker, opts BusOptions) *RelayBus`（标准化默认超时与队列容量）。
- `RelayBus.HandleOutbox(ctx context.Context, env protocol.OutboxEnvelope) (protocol.AckVerdict, error)`：
  1. 若 `b.invoker == nil` 返回 `(protocol.AckPoisonPill, ErrNilInvoker)`；
  2. 先校验 `env.Validate()`；非法信封直接返回 `(protocol.AckPoisonPill, err)`（不调目标 Actor）；
  3. 以 `stepCtx, cancel := context.WithTimeout(ctx, b.stepTimeout); defer cancel()` 调用 `b.invoker.InvokeActor(stepCtx, env.TargetActorType, env.TargetActorID, env.TargetMethod, env.Payload)`；
  4. `verdict := protocol.ClassifyAckVerdict(invokeErr)`；
  5. 序列化 `AckOutboxRequest{Seq: env.Seq, Verdict: verdict}`，使用 `ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), b.ackTimeout); defer ackCancel()` 回调 `b.invoker.InvokeActor(ackCtx, env.SourceActorType, env.SourceActorID, AckOutboxMethod, ackPayload)`；
  6. 返回 `(verdict, ackErr)`。

### 3.3 `internal/relay/wake.go`

- `WakeCoalescer`：
  - `func NewWakeCoalescer(invoker ActorInvoker, opts BusOptions) *WakeCoalescer`（内部维护 `baseCtx, baseCancel := context.WithCancel(context.Background())` 与 `closeCh chan struct{}`）；
  - `Trigger(ctx context.Context, env protocol.WakeEnvelope) error`：
    1. **锁外前置校验**：若 `w.invoker == nil` 返回 `ErrNilInvoker`；校验 `env.Validate()`；检查 `if err := ctx.Err(); err != nil { return err }`；
    2. 合并键 `wakeKey` 采用防碰撞长度编码 `(TargetActorType, TargetActorID, TargetMethod)`；
    3. **锁内原子判定与登记**：`w.mu.Lock()` → 若 `w.closed` 解锁返回 `ErrBusClosed`；若该键已有运行态记录，置 `st.pending = true` 并更新 `st.latest = env` 后解锁返回 `nil`；否则登记 `st := &wakeState{latest: env}`、**在锁内调用 `w.wg.Add(1)`**、解锁后启动单个 worker 协程；
    4. **worker 循环**（`defer w.wg.Done()`）：
       - 每次唤醒前若 `!w.disableWakeWait && w.wakeDelay > 0`，用 `timer := time.NewTimer(w.wakeDelay)` 等待 `<-timer.C` 或 `<-w.closeCh`（退出前必须 `timer.Stop()` 防泄漏）；
       - 调用独立辅助方法 `w.invokeOnce(cur)`（将 `wakePayload, _ := json.Marshal(cur)` 作为 JSON 载荷，以 `callCtx, cancel := context.WithTimeout(w.baseCtx, w.stepTimeout); defer cancel()` 调用 `w.invoker.InvokeActor(callCtx, cur.TargetActorType, cur.TargetActorID, cur.TargetMethod, wakePayload)`，避免 `deferInLoop`）；
       - 回到锁内判定：`if w.closed || !st.pending { delete(w.states, wakeKey); w.mu.Unlock(); return }`；否则取 `cur = st.latest`、清零 `st.pending = false` 解锁继续下一轮。
  - `Close()`（`sync.Once` 幂等）：锁内设 `w.closed = true` 并 `close(w.closeCh)` → **解锁后**调用 `w.baseCancel()` 与 `w.wg.Wait()`。

### 3.4 `internal/relay/inmem.go`

- `var ErrBusClosed = errors.New("relay: bus closed")`、`var ErrQueueFull = errors.New("relay: target queue full")`；
- `InMemoryBus` 实现 `protocol.Publisher`：
  - `func NewInMemoryBus(invoker ActorInvoker, opts BusOptions) *InMemoryBus`（内部持有 `baseCtx, baseCancel`、`relay *RelayBus`、`wake *WakeCoalescer`）；
  - `PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error`：
    1. **锁外前置校验**：若 `b.invoker == nil` 返回 `ErrNilInvoker`；校验 `env.Validate()`；检查 `if err := ctx.Err(); err != nil { return err }`；克隆 `env.Payload = bytes.Clone(env.Payload)`（仅入队克隆后的 `protocol.OutboxEnvelope`，**绝不携带调用方 `ctx`**）；
    2. **锁内原子入队与懒建 worker**（彻底消除 send-on-closed-channel 与 `wg.Add`/`wg.Wait` 竞争）：
       - `b.mu.Lock(); defer b.mu.Unlock()`；
       - 若 `b.closed` 返回 `ErrBusClosed`；
       - 按防碰撞目标键 `(TargetActorType, TargetActorID)` 查找或懒建 `q := make(chan protocol.OutboxEnvelope, b.queueCap)`，首次建队列时**在锁内 `b.wg.Add(1)`** 并启动唯一串行 worker；
       - 在锁内执行**非阻塞** `select { case q <- env: return nil; default: return ErrQueueFull }`；
    3. **Outbox worker 循环**（`defer b.wg.Done()`）：逐条消费 `q`，每条消费前先检查 `if b.baseCtx.Err() != nil { return }`，再以总线的干净脱离上下文 `b.baseCtx` 调用 `b.relay.HandleOutbox(b.baseCtx, item)`（确保不携带发布方 `heldTurnsKey`，从而 `AckOutbox` 与 `BoundaryActorToSelf` 绝不误报重入死锁）。
  - `PublishWake(ctx context.Context, env protocol.WakeEnvelope) error`：委托给 `b.wake.Trigger(ctx, env)`；
  - `Close()`（`sync.Once` 幂等）：锁内设 `b.closed = true` 并 `close` 全部目标队列通道 → **解锁后**调用 `b.baseCancel()`、`b.wake.Close()` 与 `b.wg.Wait()`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/relay/relay_test.go` 包含核心单测与 `TestRelay_Adversarial`（顶部 5 行注释映射 Probe 1–5）：

1. **同步重入死锁拦截 & 异步脱离验证（Probe 1 & 2）**：
   - `A -> A` 直接自调用与 `A -> B -> A` 跨 Actor 环路均返回 `errors.Is(err, ErrReentrantTurnDeadlock)`；
   - 键碰撞对抗：`("a/b", "c")` 调用 `("a", "b/c")` 绝不误判死锁；`nil` invoker 返回 `ErrNilInvoker`；
   - 在 `EnterTurnFunc(ctx, "A", "1")` 内部配合 `NewTurnLockedInvoker`：向 `InMemoryBus` 发布 `A -> B` 与 `A -> A`（`BoundaryActorToSelf`）均成功完成目标投递与 `AckOutbox`（证明 worker 脱离 `heldTurnsKey`），而在同一 `turnCtx` 内直接同步调用 `RelayBus.HandleOutbox(turnCtx, env)` 必须返回 `ErrReentrantTurnDeadlock`。
2. **`RelayBus.HandleOutbox` 毒丸/过期/重试与取消容错（Probe 3 & 4）**：
   - 目标返回 `nil` / `ErrPoisonPill` / `ErrStaleEpoch` / 瞬态错误，验证发送方 `AckOutbox` 收到的 `AckOutboxRequest{Seq, Verdict}` 100% 精准匹配；
   - 非法信封不调用目标直接返回 `AckPoisonPill`；发起方 `ctx` 取消时 `AckOutbox` 仍经 `WithoutCancel` 完成回写。
3. **`InMemoryBus` 每键保序 + 跨键并行 + 满队列反压 + 并发关闭 `-race`（Probe 1, 2 & 4）**：
   - 同目标键连续发送 `seq=1..10` 严格保序；目标 A 阻塞时目标 B 立即完成；
   - `QueueCapacity = 1` 满队返回 `ErrQueueFull`；多协程并发 `PublishOutbox` + `Close()` 在 `-race` 下零 panic、零死锁、零泄漏；关闭后新投递返回 `ErrBusClosed`。
4. **`WakeCoalescer` 单飞合并、JSON 载荷、并发关闭 `-race` 与内存清理（Probe 1, 3 & 4）**：
   - 并发触发 50 次同一 `(Type, ID, Method)` 唤醒，验证目标收到的 `jsonPayload` 可反序列化为 `protocol.WakeEnvelope`，实际调用次数 `<= 2`，结束后内部活跃键表归零；
   - 多协程并发 `Trigger` + `Close()` 在 `-race` 下零 panic 且 `Close()` 后不再触发新唤醒。
5. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`（所有导出符号在单测中 100% 可达）。
