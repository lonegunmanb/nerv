# 分片 009：`tools/specgen` TLA+ 代码生成后端、`scripts/verify-tla.go` 与真实 TLC 正负控验证

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 VI & VII、[001b-go-quality-gatekeeper-runner.md](./001b-go-quality-gatekeeper-runner.md)、[006-specgen-ir-parser-and-validator.md](./006-specgen-ir-parser-and-validator.md)、[007-specgen-go-codegen.md](./007-specgen-go-codegen.md) 与 [008-tlc-runner-and-lock-cache.md](./008-tlc-runner-and-lock-cache.md)。
> **前置依赖**：分片 `007`（`tools/specgen` Go 后端与 CLI）、`008`（`internal/tlcrunner` + `tools/tla2tools` + `proofs.lock.json` 0s 缓存）。
> **工作量预算**：`C=3, B=3, L=0 (<100 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片完成 Stage 1 形式化闭环的最后一块拼图——将冻结的 `ActorSpecIR` 编译为可被真实 `tlc2.TLC` 检验的标准 TLA+ 模型（`.tla` + `.cfg`），并打通 `001b` `scripts/check-go-quality.go` 按需调用的 `scripts/verify-tla.go` 入口（默认走 `proofs.lock.json` 0s 离线跳过）：

1. **`tools/specgen/gen_tla.go`**：实现 `GenerateTLA(ir *ActorSpecIR) (tlaBytes []byte, cfgBytes []byte, err error)`，产出确定性 LF 换行的标准 TLA+ 规约（`EXTENDS Integers, Sequences, FiniteSets, TLC`）与 TLC 配置文件（`SPECIFICATION Spec`、`INVARIANT TypeOK`、`INVARIANT OutboxAckReminderInvariant` + 自定义不变量、`PROPERTY` 时序活性）。
2. **`tools/specgen/cmd/specgen/main.go` 扩展**：新增 `--tla-out <dir>` 标志（`--go-out` 与 `--tla-out` 至少指定其一），支持生成 `<dir>/<ActorName>.tla` 与 `<dir>/<ActorName>.cfg` 并在 `--check` 模式下复用 `CheckDrift` 校验两者零漂移。
3. **`scripts/verify-tla.go`**：跨平台 Go 入口（`//go:build ignore`），采用两阶段离线优先管线——Phase 1 零网络/零 JVM 发现、生成、漂移检查并比对 `proofs.lock.json`；仅当存在未命中缓存的模型或 `--force` 时，Phase 2 才调用 `tla2tools.Ensure` 并并发运行 `tlcrunner.VerifyCached`。
4. **Tier 1 渲染单测 + `//go:build formal` 真实 TLC 正例与 4 类变异负控测试**：证明生成模型语法合法、性质非空洞、缓存 0s 生效。

- **绝对禁止事项**：
  - **严禁**在本分片编写业务 Actor 规约（`GateActor`/`TimeoutActor`/`ReflexActor` 留给 Stage 3）；
  - **严禁**在 `scripts/verify-tla.go` 中默认启用 `--force` 或绕过 `proofs.lock.json`；
  - **严禁**引入任何新的第三方 Go 依赖或创建顶层 `cmd/`。

---

## 2. 精确文件清单（共 5 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `tools/specgen/gen_tla.go` | `specgen` | `GenerateTLA(ir *ActorSpecIR) (tlaBytes, cfgBytes []byte, err error)`（按区块拆分小函数满足 `funlen <= 80`） |
| Modify | `tools/specgen/cmd/specgen/main.go` | `main` | 增量支持 `--tla-out <dir>`（与 `--go-out` 至少提供一个）及 `--check` 双文件漂移检测 |
| Create | `scripts/verify-tla.go` | `main` (`//go:build ignore`) | 两阶段离线优先验证脚本：发现 → 漂移检查/写盘 → `proofs.lock.json` 预检 → 按需 `Ensure` + 并发 `VerifyCached` |
| Create | `tools/specgen/gen_tla_test.go` | `specgen_test` | Tier 1 零 JVM 单测：确定性渲染、全字段/原语映射、`--tla-out --check` CLI 与 5 探针对抗矩阵 |
| Create | `tools/specgen/formal_negative_control_test.go` | `specgen_test` | `//go:build formal` 真实 TLC 正例（冷跑 + 0s 缓存命中）与 4 类变异负控阻断测试 |

---

## 3. 保姆级实现细则

### 3.1 `tools/specgen/gen_tla.go` TLA+ 映射契约

- **兜底提醒名解析**：`ackName := ir.AckReminderName`；为空时回退 `actorrt.DefaultAckReminderName`（与 `003`/`006`/`007` 100% 对齐）。
- **状态变量（`VARIABLES`）**：
  - 全部 `ir.ControlFields`（确定性映射并校验不与 TLA+ 保留字冲突）；
  - 固定运行时变量：`outbox`、`reminders`、`sf_wake`；
  - 当存在 `CutEffectsCall` 时：生成纯字符串变量 `inflight`（域 `{"NONE", "<Action>_S<i>", ...}`），并为每个 `IsPinned == true` 局部变量生成独立变量 `pin_<Action>_<Var>`（Stage `i` 写入、Stage `i+1` 消费后清零，彻底避免混合类型冲突）。
- **有限域与 `TypeOK`（由 `006` `[SPEC002]` 保证有界）**：
  - `bool` → `BOOLEAN`；`EnumIR` → `{"VAL1", "VAL2", ...}`；
  - 整数标量（`Bound = N`）→ `0..N`；非枚举 `string` 标量（`Bound = N`）→ `{"", "s1", ..., "sN"}`；
  - `FieldSet`（`Bound = N`）→ `v \in SUBSET DomainOf(Elem) /\ Cardinality(v) <= N`；
  - `FieldSeq`（`Bound = N`）→ `v \in Seq(DomainOf(Elem)) /\ Len(v) <= N`（**绝不在 `Init` 或量词中枚举无限 `Seq(...)`**）；
  - `outbox` → `outbox \in Seq(OutboxMsgDom) /\ Len(outbox) <= MaxOutboxLen`（`MaxOutboxLen` 默认 `2`）；
  - `FieldMap`（`Bound = N`）→ `m \in [KeyDom -> ValDom]`，其中 `ValDom` 包含哨兵空值 `SentinelVal`（string/enum 为 `"NONE"`、int 为 `0`、bool 为 `FALSE`）。
- **`Init`、`Next` 与不变量/活性翻译**：
  - `Init`：标量/集合/序列按 `FieldIR.DefaultVal`（无则 `FALSE`/`0`/`""`/`{}`/`<<>>`）初始化；**`FieldMap` 必须初始化为函数 `m = [k \in KeyDom |-> SentinelVal]`**；`outbox = <<>>`、`reminders = {}`、`sf_wake = {}`、`inflight = "NONE"`、`pin_*` 置哨兵空值；
  - 语句映射：
    - `StmtRequire` / `StmtBranchRequire` → 动作合取护卫；
    - `StmtMapSet` → 护卫 `k \in KeyDom` + `m' = [m EXCEPT ![k] = v]`；
    - `StmtMapDel` → 护卫 `k \in KeyDom` + `m' = [m EXCEPT ![k] = SentinelVal]`；
    - `StmtDomainEvalSwitch` → 翻译为所有 `Cases` 的非确定性析取（`\/`）分支；
    - `StmtEmit` → 护卫 `Len(outbox) < MaxOutboxLen`，追加消息到 `outbox'` 并将 `"<ackName>"` 并入 `reminders'`；
    - `CutWakeSelf` → 目标动作名并入 `sf_wake'`；`CutScheduleReminder`/`CutCancelReminder` → 更新 `reminders'`（紧随非 `EffectsCall` 切分点之后的纯 `StmtReturn` 尾 Stage 不生成冗余无护卫 `Next` 动作）；
    - `CutEffectsCall` → Stage `i` 置 `inflight' = "<Action>_S<i>"` 及对应 `pin_*'`，Stage `i+1` 护卫 `inflight = "<Action>_S<i>"` 并在完成后清 `inflight' = "NONE"` 与 `pin_*'`；
  - 内置环境动作（**不在 `Next` 中添加无条件 `Stutter`**）：
    - `DeliverOutboxHead`：护卫 `Len(outbox) > 0`，`outbox' = Tail(outbox)`，当 `Len(Tail(outbox)) = 0` 时从 `reminders'` 移除 `"<ackName>"`；
    - `FireReminder`：**仅针对非 `<ackName>` 的自定义 `ActionIR.ReminderName`** 触发并从 `reminders'` 移除（绝不误删 `<ackName>`）；
    - `RunWake`：消费 `sf_wake` 中目标动作并执行；
  - **必出安全不变量**：始终生成 `TypeOK` 与 **`OutboxAckReminderInvariant == Len(outbox) > 0 => "<ackName>" \in reminders`**；
  - **活性时序包装与公平性（杜绝空洞 `Init` 求值！）**：
    - `ir.Liveness` 中每条性质显式包装为时序公式：`Implies(P, Q)` 翻译为 **`P ~> Q`**，其余布尔谓词 `P`（如 `OutboxEmpty()`）翻译为 **`[]<>(P)`**；
    - 当 `len(ir.Liveness) > 0` 时，`Spec == Init /\ [][Next]_vars /\ WF_vars(DeliverOutboxHead) /\ WF_vars(RunWake)`（若有自定义 reminder 则追加 `/\ WF_vars(FireReminder)`，若有 `CutEffectsCall` 则追加所有续跑 `Stage i+1` 的 `WF_vars`）；否则 `Spec == Init /\ [][Next]_vars`。
- **`.cfg` 生成**：
  - 固定输出 `SPECIFICATION Spec`、`INVARIANT TypeOK`、`INVARIANT OutboxAckReminderInvariant`、逐条 `INVARIANT <InvName>`、逐条 `PROPERTY <LiveName>`；全 LF 换行（`\n`），零随机顺序。

### 3.2 `tools/specgen/cmd/specgen/main.go` 扩展

- 新增 `--tla-out <dir>` 标志；校验 `--spec != ""` 且（`--go-out != "" || --tla-out != ""`）；
- 当 `--tla-out != ""` 时调用 `GenerateTLA(ir)`，目标路径为 `filepath.Join(tlaOut, ir.ActorName+".tla")` 与 `filepath.Join(tlaOut, ir.ActorName+".cfg")`：
  - `--check` 模式下对两个文件均调用 `CheckDrift`，任一缺失或漂移立即返回非零；
  - 非 `--check` 模式下先 `os.MkdirAll(tlaOut, 0o755)`，复用 `007` 的 Windows 安全原子写辅助函数落盘。

### 3.3 `scripts/verify-tla.go`（两阶段离线优先管线）

- 常量与标志：`const verifyCheckDeadlock = false`（响应式 Actor 允许到达静默终态，常规验证关死锁检查；负控测试单独启用 `CheckDeadlock: true`）；标志 `--force`（默认 `false`，亦读 `NERV_FORCE_TLA`）与 `--write`（默认 `false`）。
- **Phase 1（100% 离线、零 JVM、零网络）**：
  1. 定位仓库根并扫描 `contracts/actors/*_spec.go`（字典序排序）；**无匹配文件时打印 `"verify-tla: no actor specs under contracts/actors; skipping"` 并退出 `0`**；
  2. 加载 `lock, err := tlcrunner.LoadProofLock("verification/tla/generated/proofs.lock.json")`；
  3. 对每个规约执行 `LoadAndValidate` → `GenerateTLA`；若 `--write` 则 `os.MkdirAll` 并原子写出 `verification/tla/generated/<ActorName>.{tla,cfg}`，否则对两文件执行 `CheckDrift`（漂移立即 fail-closed）；
  4. 计算 `fp := tlcrunner.ComputeFingerprint(tla, cfg, tla2tools.PinnedSHA256, verifyCheckDeadlock)`；若 `!*force && tlcrunner.CheckProofLock(lock, ir.ActorName, fp)`，标记该模型为 `CACHED (0s)`，否则置 `needsTLC = true`。
- **Phase 2（仅当 `needsTLC || *force` 时执行）**：
  1. 调用 `tla2tools.ResolveJarPath` + `tla2tools.Ensure`（若全部模型已在 Phase 1 命中缓存，连 jar 下载都不触发，真正 **0s 离线跳过**！）；
  2. 以并发上限 `max(1, runtime.GOMAXPROCS(0))` 并发调用 `tlcrunner.VerifyCached(ctx, RunOptions{..., CheckDeadlock: verifyCheckDeadlock, Force: *force, UpdateLock: *write})`；
  3. 汇总打印每个模型 `CACHED (0s)` 或 `VERIFIED (<states> states, <dur>)`，任一失败返回退出码 `1`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`tools/specgen/gen_tla_test.go`（Tier 1 零 JVM，含 `TestGenTLA_Adversarial`）**：
   - **渲染确定性与 LF 规范性（Probe 3）**：连续调用 `GenerateTLA` 两次字节 100% 一致，不含 `\r\n`；
   - **全语法覆盖**：验证 `FieldScalar`/`FieldSet`/`FieldSeq`（含 `Len(v) <= N`）/`FieldMap`（`[k \in KeyDom |-> SentinelVal]` + `EXCEPT`）、`Enum`、`StmtEmit` + `OutboxAckReminderInvariant`、`CutEffectsCall`（`inflight` + `pin_*`）、`CutWakeSelf`（`sf_wake`）、`Invariants` 与 `Liveness`（`~>` 与 `[]<>` 包装）；
   - **CLI `--tla-out` 与 `--check`**：复用单次 `go build`（Windows 带 `.exe` 后缀）验证生成 `.tla`/`.cfg`、`--check` 通过与篡改 `.cfg` 后 `--check` 非零报错；
   - 验证 `scripts/verify-tla.go` 经 `go vet ./scripts/verify-tla.go` 通过且无 `contracts/actors/*_spec.go` 时退出码为 `0`。
2. **`tools/specgen/formal_negative_control_test.go`（`//go:build formal`）**：
   - **正例 + 0s 缓存闭环** `TestSpecGen_Formal_SampleActor`：解析迷你 Actor 规约 → `GenerateTLA` 写入 `t.TempDir()` → 首次 `tlcrunner.VerifyCached(..., CheckDeadlock: false, UpdateLock: true)` 真实 TLC 通过并写锁 → 二次 `VerifyCached` 断言 `Skipped == true` 且 `< 50ms`（通过 `tools/formallock.CheckRepo(".")`）；
   - **4 类变异负控阻断测试**（函数名含 `NegativeControl`，放行于 `formallock`）：
     1. `TestSpecGen_NegativeControl_InvariantViolation`：篡改生成 `.tla` 破坏自定义不变量 → 断言真实 TLC 报不变量违例；
     2. `TestSpecGen_NegativeControl_Deadlock`：移除动作出口并以 `CheckDeadlock: true` 运行 → 断言真实 TLC 报死锁；
     3. `TestSpecGen_NegativeControl_LivenessViolation`：移除 `DeliverOutboxHead` 公平性或阻塞出队 → 断言真实 TLC 报 `[]<>(OutboxEmpty)` 活性违例；
     4. `TestSpecGen_NegativeControl_MissingAckReminder`：篡改 `StmtEmit` 省略预挂 `<ackName>` → 断言真实 TLC 报 `OutboxAckReminderInvariant` 违例。
3. **全局质检收口**：执行 `go vet ./scripts/verify-tla.go` 与 `go run ./scripts/check-go-quality.go --full --all-tla`，全部通过且热态 `< 30s`（Stage 1 全部 10 个分片圆满闭环！）。
