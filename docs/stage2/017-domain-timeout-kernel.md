# 分片 017：`internal/actor/timeout/domain` Speed 0 持续状态超时守卫内核

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.2 & §5.2 & §5.5 & §6.1，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 II、V、VI。
> **前置依赖**：Stage 1（`001b` 门禁、`002` `tools/hookspurity`）。本分片 100% 纯 Go 标准库，零外部依赖。
> **工作量预算**：`C=3, B=2, L=0 (0 LOC), S=4, G=0 => SWU=9`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建 `TimeoutActor` 的纯内存确定性 Speed 0 领域内核 `internal/actor/timeout/domain`（受 `tools/hookspurity` `HP001`–`HP005` 100% 静态守护），严格实现 v2.3 §2.2 与 §6.1 的状态超时语义：

1. **电平持续计时与中途跌假当场清零（`OnCondition`）**：`while = true` 期间启动计时（`after`），`while` 保持 `true` 的重复信号幂等不重置计时器；一旦中途跌回 `false`，**当场撤防清零并递增 `Generation`**，彻底杜绝乱序或震荡导致的过期误报。
2. **代数围栏防幽灵报警与周期续报（`OnTick`）**：每个定时回调携带武装时的 `tickGen`；凡 `tickGen != state.Generation`、已撤防（`PhaseIdle`）、已撤权（`PhaseRevoked`）、未到 `NextFireAt`、或单次模式已触发过的 Tick 一律确定性静默丢弃（零幽灵报警！）；配置 `repeat_every > 0` 时仅在 `while` 持续保持 `true` 期间按周期续报。
3. **规则撤权安全终止（`OnRevoke`）**：规则撤权后立即递增 `Generation`、进入 `PhaseRevoked` 终态并撤防待发定时器，后续任何 `OnCondition` 或滞后 `OnTick` 均不再触发报警。

- **绝对禁止事项**：
  - **严禁**调用 `time.Now()`、`time.NewTimer`、`sync`、`context` 或任何外部 I/O（`tools/hookspurity` `HP001`–`HP005` 必须 0 告警）；
  - **严禁**原地修改调用方传入的 `TimeoutState`（必须通过深拷贝 `Clone()` 返回新状态）；
  - **严禁**在本分片编写 `contracts/actors/timeout_spec.go` TLA+ 规约（留给 Stage 3）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/actor/timeout/domain/timeout.go` | `domain` | `TimeoutPhase`、`TimeoutConfig`、`TimeoutState`（含 `Clone()`）、`TimeoutEffect` 与 `OnCondition`/`OnTick`/`OnRevoke` |
| Create | `internal/actor/timeout/domain/timeout_test.go` | `domain_test` | 单次/周期触发、`true->false->true` 震荡防幽灵报警、撤权终止、时钟边界与 5 探针对抗矩阵 `TestTimeoutDomain_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/actor/timeout/domain/timeout.go`

- 枚举与纯值结构体（全部带清晰 JSON tag，零 `omitempty` 于切片/map）：
  ```go
  type TimeoutPhase string
  const (
      PhaseIdle    TimeoutPhase = "IDLE"
      PhaseArmed   TimeoutPhase = "ARMED"
      PhaseExpired TimeoutPhase = "EXPIRED"
      PhaseRevoked TimeoutPhase = "REVOKED"
  )

  type TimeoutConfig struct {
      After       time.Duration `json:"after"`        // 必填 > 0
      RepeatEvery time.Duration `json:"repeat_every"` // 可选 >= 0 (0 表示单次触发)
  }

  type TimeoutState struct {
      Phase       TimeoutPhase  `json:"phase"`
      Generation  uint64        `json:"generation"`
      After       time.Duration `json:"after"`
      RepeatEvery time.Duration `json:"repeat_every"`
      ArmedAt     *time.Time    `json:"armed_at,omitempty"`
      NextFireAt  *time.Time    `json:"next_fire_at,omitempty"`
      FireCount   uint64        `json:"fire_count"`
      AuthzEpoch  uint64        `json:"authz_epoch"`
  }

  type EffectKind string
  const (
      EffectNone     EffectKind = "NONE"
      EffectSchedule EffectKind = "SCHEDULE"
      EffectCancel   EffectKind = "CANCEL"
      EffectExpire   EffectKind = "EXPIRE"
  )

  type TimeoutEffect struct {
      Kind       EffectKind    `json:"kind"`
      Generation uint64        `json:"generation"`
      FireCount  uint64        `json:"fire_count"`
      Elapsed    time.Duration `json:"elapsed"`
      FireAt     *time.Time    `json:"fire_at,omitempty"` // EffectSchedule 或周期续报的下次触发时刻
  }
  ```
- **纯值接收者与阶段归一化约定**：
  - `TimeoutState`、`TimeoutConfig`、`TimeoutEffect` **严禁定义任何指针接收者方法**（保证 `tools/hookspurity` `HP005` 将其归类为纯值结构体），显式声明值接收者 `func (s TimeoutState) Clone() TimeoutState` 深拷贝 `ArmedAt` 与 `NextFireAt` 指针（满足 `tmgocheck` `shallow_clone_alias`）；
  - 三个归约函数入口统一调用共享 `normalizePhase(cur.Phase) (TimeoutPhase, error)`：将 `""` 归一化为 `PhaseIdle`，仅放行 `{PhaseIdle, PhaseArmed, PhaseExpired, PhaseRevoked}`，遇到未知枚举值立即 fail-closed 报错且零修改 `cur`；所有无操作返回路径均返回归一化后的 `next`（确保 `Phase` 不留空串 `""`）。
- **三大纯归约函数**：
  1. `OnCondition(cur TimeoutState, whileTrue bool, cfg TimeoutConfig, logicalNow time.Time) (TimeoutState, TimeoutEffect, error)`：
     - 入口调用 `normalizePhase(cur.Phase)` 并校验 `cfg.After > 0`、`cfg.RepeatEvery >= 0`、`!logicalNow.IsZero()`（非法返回错误且 `cur` 零修改）；
     - 若 `phase == PhaseRevoked`：返回 `(next, TimeoutEffect{Kind: EffectNone}, nil)`；
     - `whileTrue == true`：
       - 若已处于 `PhaseArmed` 或 `PhaseExpired`：幂等返回 `(next, TimeoutEffect{Kind: EffectNone}, nil)`（`After`/`RepeatEvery` 在 `PhaseIdle -> PhaseArmed` 时锁存，不重置 `ArmedAt`、`Generation` 或进行中周期配置，直到下次撤防重武装）；
       - 从 `PhaseIdle` 武装：`next.Generation++`、`next.Phase = PhaseArmed`、`next.After = cfg.After`、`next.RepeatEvery = cfg.RepeatEvery`、`t := logicalNow.UTC()`、`fire := t.Add(cfg.After)`、`next.ArmedAt = &t`、`next.NextFireAt = &fire`、`next.FireCount = 0`，返回 `EffectSchedule{Generation: next.Generation, FireAt: copyPtr(fire)}`；
     - `whileTrue == false`：
       - 若已处于 `PhaseIdle`：幂等返回 `(next, TimeoutEffect{Kind: EffectNone}, nil)`；
       - 从 `PhaseArmed` 或 `PhaseExpired` 当场撤防清零：记录 `hadPending := cur.NextFireAt != nil`、`prevGen := cur.Generation`，置 `next.Generation++`、`next.Phase = PhaseIdle`、`next.ArmedAt = nil`、`next.NextFireAt = nil`、`next.FireCount = 0`；仅当 `hadPending` 时返回 `EffectCancel{Generation: prevGen}`，否则返回 `EffectNone`（单次已到期定时器无需多余取消）。
  2. `OnTick(cur TimeoutState, tickGen uint64, logicalNow time.Time) (TimeoutState, TimeoutEffect, error)`：
     - 入口调用 `normalizePhase(cur.Phase)` 并校验 `!logicalNow.IsZero()`；
     - **幽灵拦截**：若 `phase == PhaseIdle || phase == PhaseRevoked || tickGen != cur.Generation || cur.NextFireAt == nil || logicalNow.UTC().Before(*cur.NextFireAt)`，一律幂等返回 `(next, TimeoutEffect{Kind: EffectNone}, nil)`；
     - 若 `phase == PhaseExpired && cur.RepeatEvery == 0`：单次模式已到期，幂等返回 `EffectNone`；
     - **损坏状态 fail-closed 守卫**：若 `cur.ArmedAt == nil`、`cur.RepeatEvery < 0`、`cur.NextFireAt.Before(*cur.ArmedAt)` 或 `logicalNow.UTC().Before(*cur.ArmedAt)`，立即返回明确错误且零修改 `cur`（彻底杜绝空指针 panic、无限重触发与负 `Elapsed`）；
     - 到期触发：`now := logicalNow.UTC()`、`next.Phase = PhaseExpired`、`next.FireCount++`、`elapsed := now.Sub(*cur.ArmedAt)`；
       - 若 `cur.RepeatEvery > 0`：`nextFire := now.Add(cur.RepeatEvery)`、`next.NextFireAt = &nextFire`，返回 `EffectExpire{Generation: cur.Generation, FireCount: next.FireCount, Elapsed: elapsed, FireAt: copyPtr(nextFire)}`；
       - 若 `cur.RepeatEvery == 0`：`next.NextFireAt = nil`，返回 `EffectExpire{Generation: cur.Generation, FireCount: next.FireCount, Elapsed: elapsed, FireAt: nil}`。
  3. `OnRevoke(cur TimeoutState, newAuthzEpoch uint64) (TimeoutState, TimeoutEffect, error)`：
     - 入口调用 `normalizePhase(cur.Phase)`，校验 `newAuthzEpoch > 0` 且若 `cur.AuthzEpoch > 0` 则拒绝回退（`newAuthzEpoch < cur.AuthzEpoch` 返回错误）；
     - 若已处于 `PhaseRevoked`：若 `newAuthzEpoch > cur.AuthzEpoch` 则单调推进 `next.AuthzEpoch = newAuthzEpoch`（保持 `Generation` 不变），返回 `(next, TimeoutEffect{Kind: EffectNone}, nil)`；
     - 否则记录 `hadPending := cur.NextFireAt != nil`、`prevGen := cur.Generation`，置 `next.Phase = PhaseRevoked`、`next.Generation++`、`next.ArmedAt = nil`、`next.NextFireAt = nil`、`next.AuthzEpoch = newAuthzEpoch`，若 `hadPending` 返回 `EffectCancel{Generation: prevGen}` 否则 `EffectNone`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/actor/timeout/domain/timeout_test.go`（含核心单测与 `TestTimeoutDomain_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **单次超时与周期 `repeat_every`（对齐 v2.3 §5.2 & §5.5）**：
   - 单次 `after = 2h`：武装 → `1h59m` 提前 Tick 忽略 → `2h` 精准触发 `EffectExpire`（`FireCount = 1, Elapsed = 2h, FireAt = nil`）→ 重复 `2h05m` Tick 忽略（零重复报警）；
   - 周期 `after = 24h, repeat_every = 12h`：`24h` 第 1 次触发返回 `FireAt = 36h` → `36h` 第 2 次触发（`FireCount = 2, Elapsed = 36h`）→ `while = false` 立即撤防清零。
2. **`true -> false -> true` 震荡与滞后幽灵 Tick 拦截（Probe 1 & 2）**：
   - `t=0` 武装（`gen=1, fireAt=2h`）→ `t=1h` `while=false` 撤防（`gen=2`）→ `t=1h30m` 重新 `while=true`（`gen=3, fireAt=3h30m`）→ `t=2h` 到达旧 `tickGen=1` → **必须返回 `EffectNone` 零幽灵报警**！→ `t=3h30m` 到达 `tickGen=3` 才精准触发；
   - 重复 `while=true` 保持幂等不重置 `ArmedAt`/`Generation`。
3. **撤权安全、损坏状态防 panic 与深拷贝隔离（Probe 3 & 4）**：
   - 武装后调用 `OnRevoke` 返回 `EffectCancel`，随后旧 Tick 与新 `OnCondition(true)` 均返回 `EffectNone`；重复 `OnRevoke` 更高 epoch 单调推进 `AuthzEpoch` 且不增 `Generation`；回退 `newAuthzEpoch < cur.AuthzEpoch` 报错；
   - **损坏状态对抗**：`TimeoutState{}` 传给 `OnTick` 返回规范 `PhaseIdle` + `EffectNone`；未知枚举 `TimeoutPhase("BOGUS")` 在三个归约函数均报错；`PhaseArmed` 且 `NextFireAt != nil` 但 `ArmedAt == nil`、`cur.RepeatEvery < 0`、`NextFireAt < ArmedAt` 在 `OnTick` 均 fail-closed 返回错误且零 panic；
   - 非法参数（`After <= 0`、`RepeatEvery < 0`、`logicalNow.IsZero()`）返回错误且 `cur` 零修改；修改返回 `TimeoutState`/`TimeoutEffect` 的时间指针不污染原状态。
4. **纯度与全局门禁收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认 `tools/hookspurity`、`tmgocheck` 与全部单测 0 告警全绿且 `< 30s`。
