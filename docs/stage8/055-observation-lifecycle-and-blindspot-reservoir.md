# 分片 055：观察目标三态生命周期（`Active`/`Dormant`/`Resolved`）与盲区蓄水池采样

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §6.2、[../stage4/025-store-abstraction-and-sqlite-adapter.md](../stage4/025-store-abstraction-and-sqlite-adapter.md)、[../stage4/027-runtime-engine-and-persistent-reminders.md](../stage4/027-runtime-engine-and-persistent-reminders.md) 以及 [../stage7/047-judge-answer-protocol-and-constitution-egress.md](../stage7/047-judge-answer-protocol-and-constitution-egress.md)。
> **前置依赖**：Stage 4（`025` `internal/store`、`027` `internal/runtime/engine`）、Stage 7（`047` `internal/policy` 脱敏）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 数据库无关、零 `nib`、零 TLA+ 变更** 的方式落地两项长期自主运行核心能力：

1. **观察目标三态生命周期（`internal/store` + `internal/runtime/engine/lifecycle.go`）**：
   - 在 `internal/store` 增量扩展 `UnitStatusDormant = "DORMANT"` 与 `UnitStatusResolved = "RESOLVED"`（与既有 `ACTIVE`/`ARCHIVED` 100% 向后兼容，零 SQLite DDL 迁移破坏！）；
   - **`SleepUnit`（`ACTIVE -> DORMANT`）**：释放该单元所有主动付费轮询采集器、冻结所有 `ARMED` `timeout` 计时器（按 `Remaining = max(0, NextFireAt - now)` 持久化至 `timeout_frozen` 并取消 `TimeoutDueReminder`，休眠期间零超时误报！），保留 `gate`/`neuron` 状态与在途 `reflex` 回执吸收，并注册零成本被动唤醒锚点；
   - **`WakeUnit`（`DORMANT -> ACTIVE`）**：重启轮询采集器、按 `now + Remaining` 恢复冻结的 `timeout` 提醒并清除冻结标记；冷重启 `Engine.Recover` 尊重 `DORMANT` 状态（绝不误启已休眠单元的轮询！）；
   - **`ResolveUnit`（`ACTIVE | DORMANT -> RESOLVED`）**：终态完结（与 `ARCHIVED` 同等拒绝复活，设置 `ArchivedAt = &now`，清理冻结提醒并撤权在途 `timeout`/`reflex`；待 `058` 接线 `NeuronActor` 时再扩展撤权 `neuron`）。
2. **低配额盲区蓄水池采样（`internal/runtime/blindspot/reservoir.go`）**：
   - 对未命中任何活跃 `gate`/`neuron`/`judge` 的野生信号，执行确定性可设种子 **Algorithm R 蓄水池均匀采样**（默认容量 `256` + 低配额速率上限 `MaxSamplesPerMinute`），对摘录载荷执行 `policy.EvaluateEgress` 同源凭据脱敏与 `<= 512B` UTF-8 安全截断后持久化至 `Store.StateManager("blindspot_reservoir", ...)`，供 `Cortex` 与 WebUI 巡检“规则体系漏看了什么”。

- **绝对禁止事项**：
  - **严禁**让 `ARCHIVED` 或 `RESOLVED` 终态单元经 `WakeUnit`/`LoadUnit` 死灰复燃；
  - **严禁**在 `internal/runtime/engine/`、`internal/runtime/blindspot/` 或 `internal/store/` 非测试源码中导入 SQLite、`internal/authz` 或 `nib`；
  - **严禁**在持 `sync.Mutex` 期间调用任何 `ctx`/Store/Collector I/O（100% 通过 `no_ctx_call_under_lock`）。

---

## 2. 精确文件清单（共 7 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/store/store.go` | `store` | 新增 `UnitStatusDormant`/`UnitStatusResolved` 常量与 `UnitRecord.Validate()` 放行 |
| Modify | `internal/store/storetest/conformance.go` | `storetest` | 扩展单元生命周期一致性子测试覆盖 `ACTIVE <-> DORMANT -> RESOLVED` 持久化与冷重启 |
| Create | `internal/runtime/engine/lifecycle.go` | `engine` | `FrozenTimeoutRecord` 与 `(*Engine).SleepUnit`/`WakeUnit`/`ResolveUnit`（含冻结/解冻 `timeout` 与 `Recover` `DORMANT` 豁免） |
| Create | `internal/runtime/engine/lifecycle_test.go` | `engine_test` | `SleepUnit`/`WakeUnit`/`ResolveUnit`、`DORMANT` 冷重启保休眠与 `timeout` 冻结精度单测 |
| Create | `internal/runtime/blindspot/reservoir.go` | `blindspot` | `ReservoirConfig`/`BlindspotSample`/`Reservoir`（Algorithm R 确定性采样、速率配额、脱敏截断与 `store.Store` 持久化） |
| Create | `internal/runtime/blindspot/reservoir_test.go` | `blindspot_test` | Algorithm R 有界均匀采样、速率限流、凭据脱敏、冷重启恢复与 5 探针对抗矩阵 `TestLifecycleAndBlindspot_Adversarial` |
| Modify | `internal/runtime/engine/engine.go` | `engine` | 在 `LoadUnit`/`Recover` 中识别 `UnitStatusDormant`/`UnitStatusResolved`（终态拒加载、休眠态不启轮询） |

---

## 3. 保姆级实现细则

### 3.1 `internal/store` 三态校验与 `internal/runtime/engine/lifecycle.go`（精确 `TickGen`/`NextFireAt` 同步 + 终态不可复活）

- **`internal/store/store.go` `UnitRecord.Validate()` 冻结约束**：
  - `UnitStatusDormant`（非终态，可唤醒）：要求 `ArchivedAt == nil`；
  - `UnitStatusResolved`（终态，对齐 `UnitStatusArchived`）：要求 `ArchivedAt != nil && !ArchivedAt.IsZero()`；
- 按 `unitID` 经每键容量 1 通道信号量串行化（与 `051` `cutover.go` 共用或同构，锁内零 `ctx` 调用！）；
- **`SleepUnit(ctx, unitID, reason)`**：
  1. 查 `Store.GetUnit(ctx, unitID)`：不存在 → `ErrUnitNotFound`；已 `ARCHIVED`/`RESOLVED` → `ErrUnitArchived`；已 `DORMANT` → 幂等返回 `nil`；
  2. 停止该单元全部活跃 `signal` 采集器；
  3. 扫描 `Store.ListActors(ctx, "timeout")` 属于 `unitID` 的实例：加载 `timeout.KeyTimeoutDomainState`，若命中 **`(st.Phase == PhaseArmed || (st.Phase == PhaseExpired && st.RepeatEvery > 0)) && st.NextFireAt != nil`**（同步覆盖周期重复超时！），计算 `rem := max(0, st.NextFireAt.UTC().Sub(now))`，写入 **`FrozenTimeoutRecord{ActorID, TickGen: st.Generation, RemainingNS: int64(rem), FrozenAt: now}`** 至 `Store.StateManager("timeout_frozen", actorID)`（`Set` + `Save(ctx)`），并调用 `Store.DeleteReminder(ctx, "timeout", actorID, timeout.TimeoutDueReminder)`；
  4. 更新 `UnitRecord.Status = store.UnitStatusDormant`（`ArchivedAt = nil`）落盘，在内存标记该单元为休眠态（保留 `plan` 与被动唤醒锚点，不撤权在途 `reflex`！）；
- **`WakeUnit(ctx, unitID, reason)`**：
  1. 查 `Store.GetUnit(ctx, unitID)`：不存在 → `ErrUnitNotFound`；已 `ARCHIVED`/`RESOLVED` → `ErrUnitArchived`；已 `ACTIVE` → 幂等返回 `nil`；
  2. 启动该单元 `plan.Signals` 采集器（任一失败回滚停止已启采集器并保持 `DORMANT`！）；
  3. 扫描 `Store.ListActors(ctx, "timeout_frozen")` 属于 `unitID` 的记录：加载 `timeout.KeyTimeoutDomainState`，校验 `st.Generation == rec.TickGen` 且处于活跃相 → 计算 `newFireAt := now.Add(time.Duration(rec.RemainingNS)).UTC().Truncate(time.Microsecond)` → **写回 `st.NextFireAt = &newFireAt`（`Set` + `Save(ctx)`，零 TLA+ 影响！）** → 调用 `e.scheduler.Schedule(ctx, "timeout", actorID, actors.TimeoutDueReminder, time.Duration(rec.RemainingNS))`（自动捕获真实 `TickGen`/`NextFireAt` 并递增 `scheduleSeq`，确保冷重启 `Recover` 与二次休眠均精准保留剩余时长！）→ 最后 `Remove` + `Save(ctx)` 清除 `timeout_frozen`；
  4. 更新 `UnitRecord.Status = store.UnitStatusActive` 落盘；
- **`ResolveUnit(ctx, unitID, reason)`**：
  - 已 `RESOLVED`/`ARCHIVED` 幂等返回 `nil`；否则停止采集器、撤权活跃 `timeout`/`reflex`、清除 `timeout_frozen` 并落盘 `UnitRecord{Status: store.UnitStatusResolved, ArchivedAt: &now, RetireReason: reason}`；
- `Engine.LoadUnit`（`prepareUnitRecord`）与 `Engine.Recover`：遇到 `UnitStatusResolved` 返回 `ErrUnitArchived`；遇到 `UnitStatusDormant` 时 **`prepareUnitRecord` 保留 `UnitStatusDormant`（绝不覆写为 `ACTIVE`！）**，仅登记内存被动唤醒锚点、**不启动主动轮询采集器且跳过 `recoverTimeoutReminder`**！

### 3.2 `internal/runtime/blindspot/reservoir.go`（冷重启不变 Algorithm R + `047` 凭据脱敏）

- `ReservoirConfig`：`Capacity int`（默认 `256`；`0` 取默认 `256`，`< 0` 报错）、`MaxSamplesPerMinute int`（默认 `60`，`<= 0` 取默认；内存每 `scopeKey` 1 分钟滑动窗口限流）、`MaxExcerptBytes int`（默认 `512`，`<= 0` 取默认）、`Seed int64`、`Now func() time.Time`；
- 构造与读取冻结签名（供 `059` 控制面直接复用）：
  ```go
  func NewReservoir(st store.Store, cfg ReservoirConfig) (*Reservoir, error)
  func (r *Reservoir) ListSamples(ctx context.Context, scopeKey string, limit int) (samples []BlindspotSample, seenCount int64, droppedQuotaCount int64, err error)
  ```
  - `NewReservoir` 校验 `st != nil` 且 `cfg.Capacity >= 0`（`0` 归一化为 `256`）；
  - `ListSamples` 读取 `Store.StateManager("blindspot_reservoir", scopeKey)`，按 `(ObservedAt.UTC() DESC, SignalID ASC)` 确定性排序并截断至 `limit`（`limit <= 0` 返回当前全部样本），无记录时返回非 `nil` 空切片 `[]BlindspotSample{}`、`0, 0, nil`；
- `ObserveUnmatched(ctx, scopeKey string, sample BlindspotSample) (bool, error)`：
  - 经每 `scopeKey` 容量 1 通道信号量串行化（锁内零 `ctx`！）；
  - 速率配额窗口检查（超 `MaxSamplesPerMinute` 仅递增 `DroppedQuotaCount` 并落盘返回 `(false, nil)`，绝不阻塞上游！）；
  - 对 `sample.PayloadExcerpt` 直接复用 `047` 冻结 API：`policy.EvaluateEgress(policy.EgressPolicy{MaxPayloadBytes: cfg.MaxExcerptBytes}, policy.EgressRequest{DirPath: "/", EffectiveVisibility: store.VisibilityInternal, EndpointTrust: policy.EndpointLocal, Payload: sample.PayloadExcerpt})` 执行凭据脱敏与 UTF-8 安全截断；
  - 递增 `SeenCount++`：若 `len(Samples) < Capacity` 追加；否则**无状态确定性派生每步抽取索引** `j := rand.New(rand.NewPCG(uint64(cfg.Seed), fnv64(scopeKey)^uint64(seenCount))).Int64N(seenCount)`（冷重启后无需额外 RNG 状态即可 100% 保持均匀分布与确定性复现！），若 `j < int64(Capacity)` 替换 `Samples[j]`；经 `Store.StateManager("blindspot_reservoir", scopeKey)` `Set` + `Save(ctx)` 持久化 `Samples`、`SeenCount` 与 `DroppedQuotaCount`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`internal/runtime/engine/lifecycle_test.go`（Probe 1 & 2）**：
   - **Probe 1（`SleepUnit` 冻结单次/周期 `timeout` 释放轮询 + `WakeUnit` 同步 `NextFireAt`/`TickGen` 精确续算）**：
     - 单元 `timeout = "30m"` 运行 `10m` 后调用 `SleepUnit` → 断言采集器已停止、推进时钟 `60m` 调用 `TickNow` **零超时触发**；
     - 调用 `WakeUnit` → 断言采集器恢复，再经 **冷重启 `Recover()`（或二次 `SleepUnit` → `WakeUnit`）** 验证推进 `19m` 仍未触发、推进至 `20m`（剩余时长精确恢复且 `TickGen` 匹配！）精准触发超时！
   - **Probe 2（`DORMANT` 冷重启保休眠 + `RESOLVED` 终态不可复活 + `WakeUnit` 失败回滚）**：
     - SQLite 下 `SleepUnit` 后冷重启 `Engine #2` → 断言 `LoadUnit`/`Recover` 保留 `DORMANT`、不启动采集器、不误发提醒；
     - `ResolveUnit` 后再调 `WakeUnit`/`LoadUnit` 返回 `ErrUnitArchived`；`WakeUnit` 启动采集器失败回滚保持 `DORMANT`。
2. **`internal/runtime/blindspot/reservoir_test.go`（含 `TestLifecycleAndBlindspot_Adversarial`，Probe 3–5）**：
   - **Probe 3（Algorithm R 确定性有界容量与速率配额）**：输入 `1000` 条野生事件（`Capacity = 32`），断言 `len(Samples) == 32`、`SeenCount == 1000` 且同 `Seed` 两次运行结果 100% 一致；触发 `MaxSamplesPerMinute` 限流断言零阻塞且计数准确；
   - **Probe 4（凭据脱敏、UTF-8 截断与 SQLite 冷重启位级一致恢复）**：输入含 `ghp_...` 与中文多字节超长载荷，断言落盘摘录已脱敏为 `[REDACTED]` 且 `utf8.ValidString == true`；**验证 `500` 条 → SQLite 冷重启 → `500` 条与连续 `1000` 条同 `Seed` 运行产出字节级完全一致的 `Samples` 与 `SeenCount`！**
   - **Probe 5（`storetest` 全量通过 + 零禁导与全局门禁收口）**：断言非测试源码零导入 SQLite/`internal/authz`/`nib`；执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
