# 分片 027：`internal/runtime/engine` 数据库无关实时编排引擎与持久化提醒调度器

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.5 & §6.2、[../stage3/019-actor-gate-spec-and-tla.md](../stage3/019-actor-gate-spec-and-tla.md)–[023-replay-harness-and-fake-runner.md](../stage3/023-replay-harness-and-fake-runner.md) 以及 [025-store-abstraction-and-sqlite-adapter.md](./025-store-abstraction-and-sqlite-adapter.md)–[026-local-collector-host-and-action-runner.md](./026-local-collector-host-and-action-runner.md)。
> **前置依赖**：Stage 1（`002`–`004`）、Stage 3（`019`–`022`）、Stage 4（`025` `internal/store`、`026` `LocalCollectorHost`/`LocalActionRunner`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建 `nerv` **100% 数据库无关的实时事件驱动编排引擎 `internal/runtime/engine`**——仅依赖 `internal/store.Store` 与三大 `internal/spi` 接口（**零 SQLite 导入、零 Postgres 导入、零 `nib` 导入**），将 `019`–`021` 三大真实 Model-First Actor 装配为可耐杀进程冷重启的常驻运行内核：

1. **持久化提醒调度器（`reminder.go`）**：基于 `store.ReminderStore` + `store.StateStore` 实现 `actorrt.ReminderScheduler`；调度 `TimeoutDueReminder` 时从 `timeout.KeyTimeoutDomainState` 捕获真实 `TickGen` 与 `NextFireAt`；`PollDue` 先删旧提醒再派发，并用**每键调度序号（`scheduleSeq`）守卫失败回补**（仅当本次 `dispatch` 未重新 `Schedule` 同键时才按原 `DueAt` 回补），既杜绝误删新续挂提醒，又避免永久错活锁。
2. **多单元实时编排引擎、零自死锁 `retire` 与冷重启恢复（`engine.go`）**：
   - 所有持久化 ActorID 与 Outbox `DownstreamID` 均采用自描述长度前缀编码（`encodeActorID(unitID, addr, key)`），实现跨单元隔离且**冷重启 Outbox 重放不依赖任何易失内存令牌表**；
   - `nerv { retire }` 在采集器 `sink` 回调内触发时，先在锁内标记单元退役、使用 `context.WithoutCancel(ctx)` 执行撤权/`ArchiveUnit`/`OnUnitRetired`，并通过 Engine `WaitGroup` 托管的异步协程调用 `Collectors.Stop`（彻底消除 `sink -> Stop -> <-entry.done` 自死锁！）；
   - **`Recover(ctx)` 严守宪法原则 V**：对 `PhaseReconciling`（含已撤权）绑定 `OperationBinder` 并补挂只读对账；对 `PhaseDispatched` 遇 `Revoked` 或 **`ModeNonReplayable`** 一律 Fail-Closed **零自动重放**；仅对未撤权 `ModeIdempotent`/`ModeReconcilable` 补挂续跑，并对终态实例保持 100% 零重复执行。

- **绝对禁止事项**：
  - **严禁**在 `internal/runtime/engine/` 非测试代码中导入 `modernc.org/sqlite`、`database/sql`、`internal/runtime/local`（除测试）或任何 `nib` 包；
  - **严禁**绕过真实 `GateActor`/`TimeoutActor`/`ReflexActor` 直接调 `domain`；
  - **严禁**在持锁期间调用任何接受 `ctx` 的方法或 `wg.Wait()`（遵守 `tmgocheck` `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/engine/reminder.go` | `engine` | `PersistentReminderScheduler`（实现 `actorrt.ReminderScheduler`，基于 `store.ReminderStore`、`TickGen`/`NextFireAt` 捕获与 `scheduleSeq` 防覆盖回补） |
| Create | `internal/runtime/engine/engine.go` | `engine` | `EngineConfig`、`OperationBinder`、`Engine`（`LoadUnit`/`UnloadUnit`/`Recover`/`IngestEvent`/`Start`/`Stop`/`TickNow`、静止栅栏与零自死锁 `retire`） |
| Create | `internal/runtime/engine/engine_test.go` | `engine_test` | 基于 `MemStore` 与 `SQLiteStore`（真杀进程冷重启零重发 + `non_replayable` 禁重放 + 真 `LocalCollectorHost` 内触发 `retire`）的 5 探针对抗矩阵 `TestEngine_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/engine/reminder.go`

- 编译期断言：`var _ actorrt.ReminderScheduler = (*PersistentReminderScheduler)(nil)`；
- `NewPersistentReminderScheduler(reminders store.ReminderStore, states store.StateStore, now func() time.Time) (*PersistentReminderScheduler, error)`（拒绝 `reminders == nil || states == nil`；`now == nil` 回退 `time.Now`）；内部以 `mu sync.Mutex` 保护每键单调序号 `scheduleSeq map[reminderKey]uint64`（锁内零 `ctx` 调用）；
- `Schedule(ctx, actorType, actorID, name, ttl) error`：
  1. 校验 `ctx.Err()` 与非空白参数；`now := s.now().UTC().Truncate(time.Microsecond)`；
  2. `dueAt := now.Add(ttl).UTC().Truncate(time.Microsecond)`、`var tickGen uint64`；
  3. 若 `name == timeout.TimeoutDueReminder`：经 `states.StateManager(actorType, actorID)` 只读加载 `timeout.KeyTimeoutDomainState`，若存在则取 `tickGen = st.Generation` 且当 `st.NextFireAt != nil` 时令 `dueAt = st.NextFireAt.UTC().Truncate(time.Microsecond)`；
  4. 调用 `reminders.UpsertReminder(ctx, store.ReminderRecord{...})` 成功后，加锁递增 `s.scheduleSeq[key]++`；
- `Cancel(ctx, actorType, actorID, name) error`：委托 `reminders.DeleteReminder(ctx, actorType, actorID, name)`；
- `PollDue(ctx, dispatch func(context.Context, store.ReminderRecord) error) (int, error)`：
  1. 查询 `due, err := s.reminders.ListDueReminders(ctx, s.now().UTC().Truncate(time.Microsecond))`；
  2. 对每条 `rec`：记录 `seqBefore := s.getSeq(key)` → 先调用 `reminders.DeleteReminder(...)` → 调用 `dispatch(ctx, rec)`；
  3. 若 `dispatch` 返回错误：**仅当 `s.getSeq(key) == seqBefore`（证明本次派发未重新 `Schedule` 新提醒！）时**，保持原 `rec.DueAt` 不变调用 `reminders.UpsertReminder(ctx, rec)` 回补（使 `TickNow` 下次确定性重试、`Start` 定时器按 `ReminderPollInterval` 间隔重试），并经 `errors.Join` 聚合全批错误返回。

### 3.2 `internal/runtime/engine/engine.go`

- 哨兵错误：`ErrUnitArchived`、`ErrEngineAlreadyRunning`、`ErrMaxDrainStepsExceeded`；
- 可选冷重启路由绑定接口：`type OperationBinder interface { BindOperation(operationID, provider, actionType string) error }`；
- `EngineConfig` 与 `NewEngine(cfg EngineConfig) (*Engine, error)`：
  - `Store store.Store`（必填）、`Blobs spi.BlobStore`（可选）、`Collectors spi.CollectorHost`（必填）、`Runner spi.ActionRunner`（必填）、`ReminderPollInterval time.Duration`（默认 `500ms`，拒绝 `< 0`）、`MaxDrainSteps int`（默认 `10000`，拒绝 `< 0`）、`Now func() time.Time`（nil 回退 `time.Now`，同时注入 `ReflexDomainAdapter.LogicalNow` 与 `TimeoutTickReq.LogicalNow`）、`OnUnitRetired func(ctx context.Context, unitID, reason string) error`（可选）；
  - 内部装配 `PersistentReminderScheduler` + `routingPublisher` + `relay.InMemoryBus(relay.BusOptions{DisableWakeWait: true})` + `relay.NewTurnLockedInvoker` + **确定性静止栅栏（quiescence barrier）**（在 `IngestEvent`/`TickNow`/`Recover` 返回前排空全部在途 Outbox/Wake 工作，超 `MaxDrainSteps` 返回 `ErrMaxDrainStepsExceeded`）。
- **自描述 `ActorID`/`DownstreamID` 与 `ExpectedDigests` 接缝**：
  - 统一使用 `encodeActorID(unitID, addr, key)`（长度前缀格式 `len(unitID):unitID|len(addr):addr|key`），同时作为 `GateActor.ApplyEvent` 与 `TimeoutActor.OnTick(TimeoutTickReq{TickGen: rec.TickGen, LogicalNow: now, DownstreamID: encodeActorID(unitID, timeoutAddr, key), OperationID: detOpID})` 的 `DownstreamID`；
  - `ExpectedDigests`：活态运行期按 `(downstreamID, operationID)` 缓存触发期快照供 `ReflexActor` 派发期比对 `CurrentDigests`；冷重启 Outbox 重放时若内存缓存未命中，回退使用当前最新 `GateSnapshot` 摘要（确保冷重启 Outbox 不卡死）；
  - 提醒派发处理器对永久/终态错（`errors.Is(err, actorrt.ErrPreconditionFailed)` 或单元非活跃/不存在）静默丢弃陈旧提醒并返回 `nil`（杜绝毒丸活锁！）。
- **多单元生命周期、零自死锁 `retire` 与 `Start`/`Stop`**：
  - `LoadUnit(ctx, unitID, sourcePath, plan) error`：构造 `replay.NewExprEvaluator(plan)`；查 `Store.GetUnit` 若已 `ARCHIVED` 返回 `ErrUnitArchived`，若已 `ACTIVE` 沿用 `AuthzEpoch`/`CreatedAt`；顺序启动 `plan.Signals` 采集器（`spec.ID = unitID + ":" + sig.Address`，任一失败回滚停止本单元已启动采集器）；
  - `UnloadUnit(ctx, unitID, reason string) error`（外部同步卸载）与内部 `retireUnitFromIngest(ctx, unitID, reason string) error`（采集器回调内触发）：
    1. 锁内标记单元退役/非活跃并摘出采集器 ID 列表（后续事件立即忽略），**立即解锁**；
    2. 使用 `detachCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second); defer cancel()` 执行本单元全部活跃 `TimeoutActor.Revoke`、`ReflexActor.OnRevoke`、`Store.ArchiveUnit` 与 `OnUnitRetired`；
    3. 外部 `UnloadUnit` 同步调用 `Collectors.Stop`；**由 `IngestEvent` 内触发时通过 `e.bgWG` 托管的后台协程异步调用 `Collectors.Stop`**（绝不在采集器轮询协程栈上阻塞等待 `<-entry.done`，彻底杜绝自死锁与 `context.Canceled`！）；
  - `Recover(ctx) error`：扫描 `Store.ListActors` 中属于已加载活跃单元的 `gate`/`timeout`/`reflex`：
    1. 补推未消账 Outbox（`DispatchReminder(ctx, actorrt.DefaultAckReminderName)`）；
    2. `TimeoutActor` 处于 `PhaseArmed` 或（`PhaseExpired && RepeatEvery > 0`）且 `NextFireAt != nil` 时幂等补挂 `TimeoutDueReminder`；
    3. `ReflexActor` 读取 `KeyReflexDomainState`：
       - `PhaseReconciling`（无论是否 `Revoked`）：若 `Runner` 实现 `OperationBinder` 先 `BindOperation`，再补挂 `ReflexRetryReminder`（只读对账安全且必做）；
       - `PhaseDispatched`：若 `st.Revoked` 或 **`st.Mode == ModeNonReplayable`**，**严格 Fail-Closed 零自动补挂**（遵守宪法原则 V，严禁盲目重放 `non_replayable` 与撤权活锁！）；仅当 `!st.Revoked && (st.Mode == ModeIdempotent || st.Mode == ModeReconcilable)` 时调用 `BindOperation` 并补挂 `ReflexRetryReminder`；
       - 终态（`PhaseSucceeded`/`PhaseAborted`/`PhaseUnknown`/`PhaseManualReview`）：零调度、零重发；
    4. 等待静止栅栏收敛后返回；
  - `Start(ctx) error`：拒绝重复启动（`ErrEngineAlreadyRunning`），基于 `context.Background()` 派生后台提醒轮询协程（`ReminderPollInterval`）；`Stop(ctx) error`：幂等，取消提醒轮询协程、停止全部活跃单元采集器（**不调用 `Store.ArchiveUnit`**，保留单元为 `ACTIVE` 供下次冷重启恢复！），并在锁外等待提醒协程与 `e.bgWG` 全部退出；`TickNow(ctx)`：同步执行 `PollDue` + 静止栅栏排空。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/engine/engine_test.go`（含核心单测与 `TestEngine_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（提醒续挂防覆盖与毒丸不活锁）**：
   - 周期 `TimeoutActor` 到期触发 `TickNow` → 验证 `PollDue` 先删旧提醒再派发、`RearmRepeat` 新写入的下一周期提醒不被误删；
   - `dispatch` 返回瞬态错误且未重新 `Schedule` 时按原 `DueAt` 回补、下一轮 `TickNow` 重试成功；若 `dispatch` 已 `Schedule` 新提醒后报错，断言**不回补覆盖新提醒**；`ErrPreconditionFailed` 陈旧提醒被丢弃零活锁。
2. **Probe 2（跨单元与特殊字符 `key` 隔离）**：
   - 同时加载含同名 `gate "pr_auto_merge"` 的 `unit-a` 与 `unit-b`，喂入含 `|` 的 `ResourceKey`（`"org|repo#1"`），验证 `encodeActorID` 精确还原、状态与提醒 100% 隔离。
3. **Probe 3（真实 `LocalCollectorHost` 回调内触发 `nerv { retire }` 零自死锁）**：
   - 挂载真实 `026` `LocalCollectorHost` + `MemStore`，由轮询回调触发 `IngestEvent` → `GateActor` → `ReflexActor` → `reflex.succeeded` → 命中 `nerv { retire }` → 断言在 `< 1s` 内无死锁完成、`Store.GetUnit` 为 `ARCHIVED`、`OnUnitRetired` 精准回调、采集器被干净停止、`Engine.Stop` 零泄漏。
4. **Probe 4（`LoadUnit` 部分失败回滚、`Start`/`Stop` 幂等与已归档拒绝复活）**：
   - 第 2 个 `signal` 启动采集器失败 → 断言第 1 个采集器被回滚停止；已 `ARCHIVED` 单元再次 `LoadUnit` 返回 `ErrUnitArchived`；重复 `Start` 返回 `ErrEngineAlreadyRunning`，重复 `Stop` 幂等且保持单元 `ACTIVE`。
5. **Probe 5（真实 SQLite 冷重启零重发 + `non_replayable` 禁重放 + 零 SQLite 导入红线）**：
   - 使用真实文件型 `local.OpenSQLiteStore` 启动 `Engine #1`，落盘 4 类状态：（a）已 `PhaseSucceeded` 的 `ReflexActor`、（b）`PhaseReconciling` 的在途 `ReflexActor`、（c）`PhaseDispatched + ModeNonReplayable` 与 `PhaseDispatched + Revoked` 的崩溃 `ReflexActor`、（d）`PhaseArmed` 的 `TimeoutActor` → `Stop` + `Close` 模拟杀进程 → 新建 `Engine #2` + 全新 `LocalActionRunner` → `LoadUnit` → `Recover` → `TickNow`：
     - 断言（a）执行次数仍为 `1`（零重发！）；（b）经 `BindOperation` 自动完成对账收敛 `PhaseSucceeded`；（c）两类崩溃 `PhaseDispatched` 实例执行次数为 **`0`（严守宪法 V 零盲目重放且零活锁！）**；（d）推进测试时钟后精准触发超时报警；
   - 验证 `internal/runtime/engine` 非测试源码零导入 `modernc.org/sqlite`/`database/sql`/`internal/runtime/local`/`nib`；执行 `go run ./scripts/check-go-quality.go --full` 全绿 `< 30s`。
