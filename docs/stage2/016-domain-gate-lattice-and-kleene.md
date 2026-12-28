# 分片 016：`internal/actor/gate/domain` Speed 0 连接半格、Kleene 三值逻辑与 24 排列收敛内核

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §2.3 & §5.3 & §5.5，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 II、IV、VI。
> **前置依赖**：Stage 1（`001b` 门禁、`002` `tools/hookspurity`）。本分片 100% 纯 Go 标准库，零外部依赖，可独立于 `010`–`015` 并行实现。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建 `GateActor` 的纯内存确定性 Speed 0 领域内核 `internal/actor/gate/domain`（受 Stage 1 `tools/hookspurity` `HP001`–`HP005` 100% 静态守护）：

1. **连接半格合并引擎（`lattice.go`）**：实现 6 种受控半格运算（`max_time`、`min_time`、`max`、`min`、`set_union`、`latest_by_revision`），数学上严格满足**交换律、结合律、幂等律**；其中 `latest_by_revision` 在同版本异摘要时确定性进入 `Conflict = true` 异常态，且更高版本到来时确定性覆盖并清 `Conflict`（保持三事件 `(1,A),(1,B),(2,C)` 全排列交换律！）。
2. **Kleene 三值逻辑内核（`kleene.go`）**：实现 `TriBool`（`TriUnknown`/`TriFalse`/`TriTrue`）的精确三值 `Not`/`And`/`Or` 及带 `null` 传播的比较运算，杜绝证据未齐时误判为 `false`。
3. **`GateState` 纯归约器、边沿提取与 GC 豁免（`gate.go`）**：纯函数 `ApplyObservations` 完成半格归并、`Conflict` 阻断放行（`Conflict == true` 时强制阻断布尔派生引脚避免 `rising` 误触发）、`rising`/`falling`/`changed` 边沿检测、以及 `gc { when, idle_for }` 活跃永久豁免与结案静默保留期判定。
4. **24 排列乱序收敛证明（`gate_test.go`）**：对 v2.3 §5.5 4 路事件（`4! = 24` 排列）与 `latest_by_revision` 冲突/升级（`3! = 6` 排列）执行全排列验收，证明最终事实与引脚状态 100% 唯一收敛。

- **绝对禁止事项**：
  - **严禁**调用 `time.Now()`、`math/rand`、`sync`、`context`、`net`、`os`、`reflect` 或声明包级可变 `var`（`tools/hookspurity` `HP001`–`HP005` 必须 0 告警）；
  - **严禁**在 `ApplyObservations` 中原地修改调用方传入的 `GateState`（必须通过深拷贝 `Clone()` 隔离，遵守 `tmgocheck` `shallow_clone_alias` 与 `golang-safety`）；
  - **严禁**在本分片编写 `contracts/actors/gate_spec.go` TLA+ 规约（留给 Stage 3）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/actor/gate/domain/lattice.go` | `domain` | `LatticeOp`、`SlotState`、`SlotObservation`、`MergeSlot`（6 种半格运算 + 同版异参 `Conflict`） |
| Create | `internal/actor/gate/domain/kleene.go` | `domain` | `TriBool`（`TriUnknown`/`TriFalse`/`TriTrue`）、`Not`/`And`/`Or` 与带未知态传播的比较函数 |
| Create | `internal/actor/gate/domain/gate.go` | `domain` | `GateState`（含深拷贝 `Clone()`）、`DerivedResult`、`DerivedFunc`、`ApplyResult`、`ApplyObservations`、`CanGC` |
| Create | `internal/actor/gate/domain/gate_test.go` | `domain_test` | Kleene 3×3 穷举表、6 种半格代数律、24 排列乱序收敛、`Conflict` 阻断、GC 豁免与 5 探针对抗矩阵 `TestGateDomain_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/actor/gate/domain/lattice.go`

- `type LatticeOp string`：`OpMaxTime`、`OpMinTime`、`OpMaxNumber`、`OpMinNumber`、`OpSetUnion`、`OpLatestByRevision`；
- `SlotState`（纯值 DTO，提供值接收者深拷贝 `Clone() SlotState` 供 `GateState.Clone()` 与 `MergeSlot` 无操作路径共用，切片零 `omitempty` 遵守 `dtoomitempty`）：
  ```go
  type SlotState struct {
      Op            LatticeOp  `json:"op"`
      TimeVal       *time.Time `json:"time_val,omitempty"`
      NumVal        *float64   `json:"num_val,omitempty"`
      SetVal        []string   `json:"set_val"`
      HasRev        bool       `json:"has_rev"`
      Rev           uint64     `json:"rev"`
      ValueJSON     []byte     `json:"value_json"`
      PayloadDigest string     `json:"payload_digest,omitempty"`
      Conflict      bool       `json:"conflict"`
  }
  ```
- `SlotObservation`：`Slot string`（非空白）、`Op LatticeOp`（合法枚举）、`TimeVal *time.Time`（非 nil 时要求 `!TimeVal.IsZero()` 并归一化至 UTC）、`NumVal *float64`（拒绝 `NaN`/`Inf`）、`SetItems []string`、`Rev uint64`、`ValueJSON []byte`；
- `MergeSlot(cur SlotState, hasCur bool, obs SlotObservation) (SlotState, error)`（无操作分支一律返回 `cur.Clone()`，绝不与输入共享切片/指针）：
  - 校验 `strings.TrimSpace(obs.Slot) != ""`、`obs.Op` 为合法枚举，且若 `hasCur && cur.Op != obs.Op` 返回错误；
  - `OpMaxTime` / `OpMinTime`：`obs.TimeVal == nil` 时保持当前（`!hasCur` 则初始化 `{Op: obs.Op, SetVal: []string{}}`）；非 nil 时拒绝 `obs.TimeVal.IsZero()`，在 `cur.TimeVal == nil` 或更晚/更早时写入新拷贝 UTC `time.Time`；
  - `OpMaxNumber` / `OpMinNumber`：`obs.NumVal == nil` 时保持当前（`!hasCur` 则初始化 `{Op: obs.Op, SetVal: []string{}}`）；非 nil 时拒绝 `NaN`/`Inf` 并归一化 `if v == 0 { v = 0 }`（消除 `-0.0` vs `+0.0` 破坏交换律！），在 `cur.NumVal == nil` 或更大/更小时写入新拷贝；
  - `OpSetUnion`：合并 `cur.SetVal` 与 `obs.SetItems`，去重并字典序排序（绝不返回 `nil` 切片）；
  - `OpLatestByRevision`：先经 `canonicalJSON(obs.ValueJSON)` 规范化——使用 `dec := json.NewDecoder(bytes.NewReader(raw)); dec.UseNumber()` 解码至 `any`（保留 >53-bit 精确整数如 GitHub/snowflake ID！），再做二次 `dec.Decode(&struct{}{})` 确认 `io.EOF`（拒绝空字节、畸形 JSON 与尾随垃圾），重新编码并计算 `digest := sha256Hex(canon)`：
    - `!hasCur || !cur.HasRev || obs.Rev > cur.Rev` → 置 `HasRev = true`、`Rev = obs.Rev`、`ValueJSON = bytes.Clone(canon)`、`PayloadDigest = digest`、`Conflict = false`；
    - `obs.Rev < cur.Rev` → 返回 `cur.Clone()`（忽略迟到旧版本）；
    - `obs.Rev == cur.Rev` → 若 `cur.Conflict` 为真或 `cur.PayloadDigest != digest`，置 **`Conflict = true`、`ValueJSON = nil`、`PayloadDigest = ""`**（确保 `(1,A),(1,B)` 与 `(1,B),(1,A)` 的 `SlotState` 100% 严格 `DeepEqual` 交换律！）；若摘要一致则幂等返回 `cur.Clone()`。

### 3.2 `internal/actor/gate/domain/kleene.go`

- `type TriBool int8`：`TriUnknown TriBool = 0`、`TriFalse TriBool = -1`、`TriTrue TriBool = 1`；
- `Not(a TriBool) TriBool`：`True->False`、`False->True`、`Unknown->Unknown`；
- `And(a, b TriBool) TriBool`：任一 `False` → `False`；两者皆 `True` → `True`；其余 → `Unknown`；
- `Or(a, b TriBool) TriBool`：任一 `True` → `True`；两者皆 `False` → `False`；其余 → `Unknown`；
- 辅助比较：`TimeGTE(a, b *time.Time) TriBool`、`TimeLT(a, b *time.Time) TriBool`、`StrEq(a, b *string) TriBool`（任一操作数为 `nil` 返回 `TriUnknown`）。

### 3.3 `internal/actor/gate/domain/gate.go`

- `GateState`（纯值结构体，全部 map 字段带无 `omitempty` JSON tag，实现深拷贝 `Clone() GateState`：复用 `SlotState.Clone()` 逐项深拷贝 `Slots`、`Pins`、`ResolvedAt` 指针，满足 `tmgocheck` `shallow_clone_alias` 与 `dtoomitempty`）：
  - `Slots map[string]SlotState` (`json:"slots"`)
  - `Pins map[string]TriBool` (`json:"pins"`)
  - `Conflict bool` (`json:"conflict"`)
  - `ResolvedAt *time.Time` (`json:"resolved_at,omitempty"`)
- `type DerivedResult struct { Pins map[string]TriBool; GCWhen TriBool }`
- `type DerivedFunc func(slots map[string]SlotState) DerivedResult`
- `ApplyResult`：`Rising []string` (`json:"rising"`)、`Falling []string` (`json:"falling"`)、`Changed []string` (`json:"changed"`)、`Conflict bool` (`json:"conflict"`)（所有切片按字典序排序且非 `nil`）；
- `ApplyObservations(cur GateState, obsList []SlotObservation, eval DerivedFunc, logicalNow time.Time) (GateState, ApplyResult, error)`：
  1. 校验 `eval != nil` 与 `!logicalNow.IsZero()`；对 `cur` 做 `next := cur.Clone()`（若 `obsList` 中途任一项校验/合并失败，立即返回 `(GateState{}, ApplyResult{}, err)` 且调用方传入的 `cur` 零修改）；
  2. 依次对 `obsList` 调用 `MergeSlot` 更新 `next.Slots`；
  3. 计算 `next.Conflict`（任意槽位 `Conflict == true` 即为 `true`）；
  4. 向 `eval` 传入 **`next.Slots` 的深拷贝**（防止外部 `DerivedFunc` 原地篡改 `next.Slots`），并将 `derived.Pins` 克隆到非 `nil` `map[string]TriBool`；**当 `next.Conflict == true` 时，将所有 `next.Pins` 强制降级为 `TriUnknown`**（阻断放行，绝不触发 `rising` 边沿！）；
  5. 取 **`cur.Pins` 与 `next.Pins` 键的排序并集**逐一比对（确保某引脚从 `TriTrue` 消失时仍精准发射 `Falling` 与 `Changed`！）：
     - `prev != TriTrue && now == TriTrue` → 加入 `Rising`；
     - `prev == TriTrue && now != TriTrue` → 加入 `Falling`；
     - `prev != now` → 加入 `Changed`；
  6. 更新 GC 时间戳：若 `derived.GCWhen == TriTrue` 且 `!next.Conflict`：若 `next.ResolvedAt == nil` 则记为 `logicalNow.UTC()`（已有则保持最早结案时间）；否则清空 `next.ResolvedAt = nil`（未结案状态永久豁免 GC！）。
- `CanGC(state GateState, logicalNow time.Time, idleFor time.Duration) bool`：仅当 `!logicalNow.IsZero() && !state.Conflict && state.ResolvedAt != nil && idleFor > 0 && logicalNow.Sub(*state.ResolvedAt) >= idleFor` 返回 `true`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/actor/gate/domain/gate_test.go`（含核心单测与 `TestGateDomain_Adversarial`，顶部 5 行注释映射 Probe 1–5）：

1. **Kleene 3×3 穷举真值表**：穷举 `Not`/`And`/`Or` 全部组合，验证 `And(TriFalse, TriUnknown) == TriFalse`、`Or(TriTrue, TriUnknown) == TriTrue` 及 `nil` 时间比较返回 `TriUnknown`。
2. **24 排列全量乱序收敛证明（v2.3 §5.5 `supplier_order`）**：
   - 构造 `delay_mail`、`reship_mail`、`carrier_track`、`warehouse_grn` 4 个事件，生成全部 **`4! = 24` 种排列**（并追加重复投递），依次喂入 `ApplyObservations`，断言 24 种排列收敛出的最终 `Slots`、`Pins`（`awaiting_waybill`、`transit_blocked`、`resolved`）与 `Conflict` **100% 完全一致**！
3. **`latest_by_revision` 冲突、>53-bit 整数与交换律证明（Probe 2 & 3）**：
   - 同版本等价不同格式 JSON（`{"a":1,"b":2}` vs `{"b": 2, "a": 1}`）不误报冲突；
   - 同版本不同 >53-bit 整数（`{"id":9007199254740992}` vs `{"id":9007199254740993}`）精准识别为 `Conflict == true`（验证 `UseNumber()`）；空字节、畸形 JSON 与尾随垃圾返回错误；
   - 同版本异参 `(rev=1, "APPROVED")` vs `(rev=1, "CHANGES_REQUESTED")` 两种到达顺序产出的 `SlotState` **100% 严格 `DeepEqual`**（`Conflict == true`、`ValueJSON == nil`、`PayloadDigest == ""`），所有布尔引脚强制 `TriUnknown`；
   - `(1, A)`、`(1, B)`、`(2, C)` 全部 `3! = 6` 种排列最终均收敛为 `(rev=2, C, Conflict=false)`；`-0.0` 与 `+0.0` 归并保持交换律。
4. **GC 永久豁免、引脚消失、批中回滚与深拷贝隔离（Probe 3 & 4）**：
   - 未结案静默 `45d` 后 `CanGC == false`；结案后 `29d23h` 为 `false`，`30d` 为 `true`；`logicalNow` 零值返回 `false`；
   - `cur.Pins["ready"] == TriTrue` 在下一次 `eval` 中不再返回 `"ready"` 时精准发射 `Falling = ["ready"]` 与 `Changed = ["ready"]`；
   - `obsList` 第 2 项非法（空 `Slot` 或未知 `Op`）失败时验证 `cur` 零修改；`DerivedFunc` 试图原地修改入参 `slots` 不影响返回的 `next.Slots`。
5. **纯度与全局门禁收口**：执行 `go run ./scripts/check-go-quality.go --full`，确认 **`tools/hookspurity`（`HP001`–`HP005`）**、`tmgocheck`（`shallow_clone_alias`/`dtoomitempty`）与全部单测 0 告警全绿且 `< 30s`。
