# 分片 003：`internal/actorspec` 编译期标记原语与 `internal/actorrt` 单键原子运行时底座

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §3.4，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 II、III、V、VI。
> **前置依赖**：分片 `002`（`internal/protocol`）。
> **工作量预算**：`C=5, B=3, L=0 (0 LOC), S=4, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建供 `contracts/actors/*_spec.go` 导入的零运行时编译期 AST 标记包 `internal/actorspec`，以及供分片 `007` 生成的 `*_actor.gen.go` 与分片 `005` SQLite 持久化层共同对接的受控 Actor 运行时与内存测试底座 `internal/actorrt`：

1. **`internal/actorspec`**：100% 纯 Go 标准库（仅 `cmp`、`time`），冻结 `Domain`、`Effects`、`Ctx`、`Eval`、`DomainResp`、`PinID` 及 `Set*`/`Seq*`/`Map*`/`Implies`/`OutboxEmpty` 编译期标记函数（供分片 `006` `tools/specgen` 解析器逐字匹配）。
2. **`internal/actorrt`**：仅依赖 Go 标准库 + `internal/protocol`（零 `dapr` / 零 `nib` / 零第三方依赖），定义极薄且与 Dapr 语义对齐的 `StateManager` 持久化接口，提供单键原子信封 `PersistedEnvelope[TCtrl, TDom]`（`KeyActorEnvelope = "nerv:actor:envelope"`）、每实例 `Runtime[TCtrl, TDom]`、`SaveAtomic`（写失败强制 `Flush` 丢弃脏缓存）、`SkipUnchangedSave`（同源归一化字节对比）、**投递前预挂 `AckReminderName` 的崩溃安全 `FlushHeadOutbox`**、`AckOutbox`（经 `protocol.LookupOutboxTransition` 确定性消账 + 死信钩子）、内存测试底座 `MemHarness`（含故障注入与双层 staged/committed 缓存），以及 `-tags with_tla` NDJSON 状态跃迁轨迹写入器。

- **绝对禁止事项**：
  - **严禁**在 `internal/actorspec` 或 `internal/actorrt` 中引入第三方依赖（不引入 `dapr/go-sdk`、`modernc.org/sqlite` 或 `nib`）；
  - **严禁**修改 `tools/hookspurity`、`internal/protocol` 或 `internal/spi`；
  - **严禁**创建顶层 `cmd/` 目录。

---

## 2. 精确文件清单（共 9 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/actorspec/markers.go` | `actorspec` | 冻结编译期标记接口、容器/逻辑泛型函数签名（零运行时副作用） |
| Create | `internal/actorspec/markers_test.go` | `actorspec_test` | 验证所有标记函数的编译期契约与默认返回值（确保 `deadcode -test` 零告警） |
| Create | `internal/actorrt/envelope.go` | `actorrt` | `KeyActorEnvelope`、哨兵错误、`PersistedEnvelope`、`TransitionTrace`、`CloneDomain`、`SortedKeys` 与不可变容器纯函数 |
| Create | `internal/actorrt/runtime.go` | `actorrt` | `StateManager`、`ReminderScheduler`、`FallbackHandler`、`Config[TCtrl, TDom]` 与 `Runtime[TCtrl, TDom]` 核心方法 |
| Create | `internal/actorrt/mem_harness.go` | `actorrt` | `MemStateManager`（双层 staged/committed 缓存 + 故障注入）、`MemReminderScheduler` 与 `MemHarness[TActor]` |
| Create | `internal/actorrt/trace_nop.go` | `actorrt` | `//go:build !with_tla` 零开销 `SetTraceWriter` 与 `EmitTransitionTrace` 空实现 |
| Create | `internal/actorrt/trace_tla.go` | `actorrt` | `//go:build with_tla` 并发安全 NDJSON 跃迁轨迹写入器（支持 `SetTraceWriter` 与无残留句柄的 `NERV_TLA_TRACE_FILE`） |
| Create | `internal/actorrt/runtime_test.go` | `actorrt_test` | 运行时核心语义、故障回滚、前置提醒与 5 探针对抗矩阵 `TestActorRuntime_Adversarial` |
| Create | `internal/actorrt/trace_tla_test.go` | `actorrt_test` | `//go:build with_tla` NDJSON 轨迹格式、多协程并发写与 Windows 安全 `t.TempDir()` 文件输出单测 |

---

## 3. 保姆级实现细则（跨分片冻结签名）

### 3.1 `internal/actorspec/markers.go`（分片 `006` 解析器将逐字匹配）

```go
package actorspec

import (
	"cmp"
	"time"
)

type Domain interface{ IsActorDomain() }
type Effects interface{ IsActorEffects() }

type Ctx struct{}

func (c *Ctx) Require(cond bool)                                                    {}
func (c *Ctx) BranchRequire(cond bool)                                              {}
func (c *Ctx) SingleFlight()                                                        {}
func (c *Ctx) Emit(boundary, targetActor, targetID, targetMethod string, kv ...any) {}
func (c *Ctx) WakeSelf(targetMethod, reason string)                                 {}
func (c *Ctx) ScheduleReminder(name string, ttl time.Duration)                      {}
func (c *Ctx) CancelReminder(name string)                                           {}

func Eval[TOut comparable](call TOut, err ...error) TOut                         { return call }
func EvalResp[TOut comparable, TResp any](out TOut, resp TResp, err ...error) TOut { return out }
func DomainResp[TResp any]() TResp                                             { var z TResp; return z }
func PinID[T comparable](id T) T                         { return id }

func SetHas[T cmp.Ordered](set []T, item T) bool { return false }
func SetLen[T cmp.Ordered](set []T) int          { return 0 }
func SetPeek[T cmp.Ordered](set []T) T           { var z T; return z }
func SetAdd[T cmp.Ordered](set *[]T, item T)     {}
func SetDel[T cmp.Ordered](set *[]T, item T)     {}

func SeqLen[T comparable](seq []T) int             { return 0 }
func SeqHas[T comparable](seq []T, item T) bool    { return false }
func SeqHead[T comparable](seq []T) T              { var z T; return z }
func SeqTail[T comparable](seq []T) []T            { return nil }
func SeqAppend[T comparable](seq []T, item T) []T  { return nil }
func SeqPrepend[T comparable](item T, seq []T) []T { return nil }
func SeqRemove[T comparable](seq []T, item T) []T  { return nil }

func MapGet[K cmp.Ordered, V any](m map[K]V, key K) V       { var z V; return z }
func MapSet[K cmp.Ordered, V any](m *map[K]V, key K, val V) {}
func MapDel[K cmp.Ordered, V any](m *map[K]V, key K)        {}

func Implies(lhs, rhs bool) bool { return !lhs || rhs }
func OutboxEmpty() bool          { return true }
```

### 3.2 `internal/actorrt/envelope.go`

- 常量与哨兵错误：
  - `const KeyActorEnvelope = "nerv:actor:envelope"`
  - `const DefaultAckReminderName = "nerv_outbox_ack_retry"`
  - `var ErrStateNotFound = errors.New("actorrt: state not found")`
  - `var ErrPreconditionFailed = errors.New("actorrt: precondition failed")`
- `PersistedEnvelope[TCtrl, TDom]`（遵循 `tmgocheck` `dtoomitempty`：切片字段 `Outbox` 不加 `omitempty`）与无条件导出的 `TransitionTrace`（确保 `!with_tla` 与 `with_tla` 构建签名 100% 一致）：
  ```go
  type PersistedEnvelope[TCtrl, TDom any] struct {
      Control       TCtrl                     `json:"control"`
      Domain        TDom                      `json:"domain"`
      Outbox        []protocol.OutboxEnvelope `json:"outbox"`
      NextOutboxSeq uint64                    `json:"next_outbox_seq"`
  }

  type TransitionTrace struct {
      ActorType string `json:"actor_type"`
      ActorID   string `json:"actor_id"`
      Action    string `json:"action"`
      Seq       uint64 `json:"seq"`
      Control   any    `json:"control"`
      Domain    any    `json:"domain"`
      OutboxLen int    `json:"outbox_len"`
  }
  ```
- 确定性纯函数（供 `007` 生成代码调用，严禁别名篡改输入；`SeqAppend` 必须使用完整切片表达式 `append(seq[:len(seq):len(seq)], item)` 遵守 `golang-safety` 规则 3）：
  - `CloneViaJSON[T any](in T) (T, error)` 与 `Cloner[T]` 快路径 `CloneDomain[T any](in T) (T, error)`；
  - `SortedKeys[K cmp.Ordered, V any](m map[K]V) []K`；
  - `SetHas`, `SetAdd`（升序去重）, `SetDel`, `SetPeek`（最小有序元素，空集返回零值）；
  - `SeqHas`, `SeqHead`, `SeqTail`, `SeqAppend`, `SeqPrepend`, `SeqRemove`（移除首个匹配项）；
  - `MapGet`, `MapSet`（克隆后写入）, `MapDel`（克隆后删除）。

### 3.3 `internal/actorrt/runtime.go`

- **持久化与外部协作接口**（均在消费者侧定义，零第三方依赖；`Runtime` 严禁在持有 `sync.Mutex` 期间调用任何接收 `ctx` 的方法以遵守 `tmgocheck` `no_ctx_call_under_lock`）：
  ```go
  type StateManager interface {
      Get(ctx context.Context, key string, out any) error // 键不存在时必须返回 ErrStateNotFound
      Set(ctx context.Context, key string, val any) error
      Contains(ctx context.Context, key string) (bool, error)
      Save(ctx context.Context) error
      Flush(ctx context.Context) error
      Remove(ctx context.Context, key string) error
  }

  type ReminderScheduler interface {
      Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error
      Cancel(ctx context.Context, actorType, actorID, name string) error
  }

  type FallbackHandler func(ctx context.Context, env protocol.OutboxEnvelope) error
  ```
- `Config[TCtrl, TDom any]`：`ActorType string`、`ActorID string`、`State StateManager`、`Publisher protocol.Publisher`、`Fallback FallbackHandler`、`Reminders ReminderScheduler`、`OnDeadLetter func(ctx context.Context, env protocol.OutboxEnvelope)`（可选死信可观测钩子）、`AckReminderName string`（空则回退 `DefaultAckReminderName`）、`AckRetryTTL time.Duration`（`<=0` 回退 `5 * time.Second`）、`InitEnvelope func() PersistedEnvelope[TCtrl, TDom]`、`SkipUnchangedSave bool`。
- **同源归一化序列化器**：`Load` 与 `SaveAtomic` 共用同一内部函数 `marshalNormalized(env)`（将 `env.Outbox == nil` 规范化为 `[]protocol.OutboxEnvelope{}` 再 `json.Marshal`），杜绝 `null` vs `[]` 基准失配。
- `Runtime[TCtrl, TDom any]` 核心行为：
  1. `Load(ctx context.Context) (PersistedEnvelope[TCtrl, TDom], bool, error)`：
     - 若 `!Contains(KeyActorEnvelope)`，清除已有基准缓存（`hasBaseline = false`、`baselineBytes = nil`）并返回 `(InitEnvelope(), false, nil)`；
     - 否则反序列化，用 `marshalNormalized` 记录基准快照字节与 `hasBaseline = true`；若加载失败严禁更新基准或缓存残缺状态。
  2. `SaveAtomic(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error`：
     - 用 `marshalNormalized` 计算本次字节；若 `SkipUnchangedSave && hasBaseline && bytes.Equal(raw, baselineBytes)` 直接返回 `nil`；
     - 调用 `State.Set(ctx, KeyActorEnvelope, normalizedEnv)` → `State.Save(ctx)`；
     - **仅在 `State.Save(ctx) == nil` 后更新 `baselineBytes = raw` 与 `hasBaseline = true`**；
     - **若 `Set` 或 `Save` 失败**：使用 `context.WithoutCancel(ctx)` 调用 `State.Flush(...)` 丢弃脏 staged 写入（符合 `tmgocheck` `defercancelctx`），若 `Flush` 也失败则清除 `hasBaseline = false`，最后返回原始错误（不污染旧基准，确保重试相同 `env` 不会被 `SkipUnchangedSave` 误跳过）。
  3. `EnqueueOutbox(env *PersistedEnvelope[TCtrl, TDom], msg protocol.OutboxEnvelope) error`：
     - **零失败污染**：在局部副本上计算 `candidate := msg; candidate.Seq = env.NextOutboxSeq + 1; candidate.Payload = bytes.Clone(msg.Payload)`，先执行 `candidate.Validate()`；**校验通过后**才递增 `env.NextOutboxSeq = candidate.Seq` 并追加 `candidate` 到 `env.Outbox`（校验失败时 `env` 零修改）。
  4. `FlushHeadOutbox(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error`：
     - `len(env.Outbox) == 0` 直接返回 `nil`；
     - **崩溃安全铁律（预挂提醒在前，外发投递在后）**：若 `Reminders != nil`，先调用 `Reminders.Schedule(ctx, ActorType, ActorID, ackReminderName, ackRetryTTL)`；提醒注册失败直接返回错误（绝不裸发无兜底消息）；
     - 仅投递队头 `head := env.Outbox[0]`（头阻塞保序）：优先 `Publisher.PublishOutbox(ctx, head)`，若 `Publisher == nil` 则走 `Fallback(ctx, head)`，两者皆空返回错误；**投递失败时严禁取消已预挂的兜底提醒**。
  5. `AckOutbox(ctx context.Context, seq uint64, verdict protocol.AckVerdict) (bool, error)`：
     - 加载最新信封；若 `len(env.Outbox) == 0` 或 `env.Outbox[0].Seq != seq` 返回 `(false, nil)`（幂等忽略乱序/重复 Ack）；
     - 调用 `protocol.LookupOutboxTransition(protocol.OutboxDispatched, verdict)`：
       - `DirectiveAdvance` / `DirectiveDropStale` / `DirectiveDeadLetter`：先记下 `popped := env.Outbox[0]`，弹出队头并 `SaveAtomic`（写盘失败返回 `(false, err)`）；写盘成功后，若为 `DirectiveDeadLetter` 且 `OnDeadLetter != nil` 调用 `OnDeadLetter(ctx, popped)`；随后若队列变空且 `Reminders != nil` 则调用 `Reminders.Cancel`（失败返回 **`(true, err)`**，明确告知状态已推进但清理失败）；若仍有后续条目则调用 `FlushHeadOutbox`（失败同样返回 **`(true, err)`**）；全成功返回 `(true, nil)`；
       - `DirectiveRetry`：保留队头；若 `Reminders != nil` 确保 `Reminders.Schedule` 成功（失败返回 **`(false, err)`**），成功返回 `(false, nil)`；
       - `DirectiveInvalid`：返回 `(false, err)`。

### 3.4 `internal/actorrt/mem_harness.go` 与 `trace_tla.go` / `trace_nop.go`

- `MemStateManager`（与分片 `005` `SQLiteStateManager` 共守同一 `StateManager` 契约）：
  - 所有方法入口先检查 `if err := ctx.Err(); err != nil { return err }`（使已取消 `ctx` 下 `SaveAtomic` 必须通过 `context.WithoutCancel` 才能回滚，成为可杀死强 Oracle）；
  - 双层 map：`committed map[string][]byte`、`staged map[string][]byte`、`stagedDeletes map[string]struct{}`（通过 JSON 深度隔离）；
  - **读己之写语义（Read-Your-Own-Writes）**：`Get`/`Contains` 优先查 `stagedDeletes`（命中则返回 `ErrStateNotFound` / `false`），再查 `staged`，最后查 `committed`；`Set` 写 `staged[key]` 并删除 `stagedDeletes[key]`；`Remove` 记 `stagedDeletes[key]` 并删除 `staged[key]`；
  - `Save` 失败（含 `FailNextSave` 注入错误）**严禁自动清空 `staged`/`stagedDeletes`**（必须保留脏 staged 直到调用方显式 `Flush`，确保回滚测试为强 Oracle）；
  - 提供 `FailNextSave(err error)`、`FailNextGet(err error)`、`FlushCount() int`、`SaveCount() int`。
- `MemReminderScheduler`：记录活跃提醒集与 `ScheduledCount` / `CanceledCount`，支持 `FailNextSchedule(err error)` 与 `FailNextCancel(err error)`。
- `MemHarness[TActor any]`：导出 `NewMemHarness[TActor any](factory func(actorID string, sm *MemStateManager) TActor) *MemHarness[TActor]`、`GetOrCreate(actorID string) TActor`、`State(actorID string) *MemStateManager`、`DropCache(actorID string)`（丢弃 `TActor` 实例但保留其 `MemStateManager` 模拟钝化冷重启），全方法锁内无任何 `ctx` 调用且通过 `-race`。
- `trace_nop.go`（`//go:build !with_tla`）：空实现 `SetTraceWriter(io.Writer)` 与 `EmitTransitionTrace(TransitionTrace)`。
- `trace_tla.go`（`//go:build with_tla`）：以 `sync.Mutex` 保护 `traceWriter io.Writer`；当 `traceWriter != nil` 直接写入单行 NDJSON；当 `traceWriter == nil` 且 `NERV_TLA_TRACE_FILE` 非空时，在锁内按 `os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)` 写入并立即 `Close()`（绝不缓存常驻文件句柄，确保 Windows `t.TempDir()` 与 `t.Setenv` 零文件锁冲突）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/actorspec/markers_test.go`**：调用 `markers.go` 全部导出方法/泛型函数，验证零 panic、默认返回值与 `deadcode -test` 100% 可达。
2. **`internal/actorrt/runtime_test.go`（含 `TestActorRuntime_Adversarial`，顶部 5 行注释映射 Probe 1–5）**：
   - **默认构建 `deadcode -test` 全覆盖**：显式覆盖 `CloneViaJSON`、`CloneDomain`、`SortedKeys`、`SetHas`/`SetAdd`/`SetDel`/`SetPeek`、`SeqHas`/`SeqHead`/`SeqTail`/`SeqAppend`/`SeqPrepend`/`SeqRemove`、`MapGet`/`MapSet`/`MapDel`、`SetTraceWriter`、`EmitTransitionTrace`；
   - **SaveAtomic 脏写回滚 + 已取消 `ctx` 强 Oracle（Probe 3 & 4）**：`FailNextSave` 后验证 `FlushCount() == 1`、`staged` 被清空、旧基准未被污染（重试同一 `env` 时不会误跳过 `Save`）；在已取消 `ctx` 下验证 `SaveAtomic` 仍通过 `WithoutCancel` 成功清空 `staged`；
   - **SkipUnchangedSave（Probe 3）**：状态未变时 `SaveCount()` 不增，外部 `Remove` 后重新 `Load` 再 `SaveAtomic` 正常落盘；
   - **`EnqueueOutbox` 失败零污染（Probe 4）**：传入非法 `OutboxEnvelope` 失败后验证 `env.NextOutboxSeq` 与 `len(env.Outbox)` 均未变；合法入队后修改原 `msg.Payload` 切片不影响已入队副本；
   - **预挂提醒先于投递 + 投递失败保提醒（Probe 3 & 4）**：验证 `Schedule` 严格早于 `PublishOutbox`；`Schedule` 失败时 `PublishOutbox` 调用次数为 `0`；`PublishOutbox` 失败时提醒仍保持活跃（`CanceledCount == 0`）；
   - **`AckOutbox` 全分支（Probe 1 & 2）**：乱序 `seq` 返回 `(false, nil)`；`AckRetryable` 保留队头且 `Schedule` 失败返回 `(false, err)`；`AckPoisonPill` 弹出队头并触发 `OnDeadLetter`；`AckOK` 弹出后若 `Cancel` 或续发 `FlushHeadOutbox` 失败返回 `(true, err)`；
   - **冷重启与并发 `-race`（Probe 2 & 3）**：`MemHarness.DropCache` 恢复状态与未消账 Outbox；多协程并发操作不同 `actorID` 零竞争零串扰。
3. **`internal/actorrt/trace_tla_test.go`（`//go:build with_tla`）**：验证并发 `EmitTransitionTrace` 输出合法完整 NDJSON 行，以及 `SetTraceWriter(nil)` + `t.Setenv("NERV_TLA_TRACE_FILE", filepath.Join(t.TempDir(), "trace.ndjson"))` 在 Windows 上无文件锁残留并可被 `t.TempDir()` 干净清理。
4. **全局质检收口**：执行 `go run ./scripts/check-go-quality.go --full` 与 `go test -tags=with_tla -count=1 ./internal/actorrt/...`，均退出 `0` 且 `< 30s`。
