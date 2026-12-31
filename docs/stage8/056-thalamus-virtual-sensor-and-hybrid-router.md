# 分片 056：`internal/runtime/thalamus` 丘脑多目标虚拟感官合并与亚毫秒混合路由

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §6.2、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md) 以及 [055-observation-lifecycle-and-blindspot-reservoir.md](./055-observation-lifecycle-and-blindspot-reservoir.md)。
> **前置依赖**：Stage 1（`002` `spi.CollectorHost`）、Stage 8（`055` `store.UnitStatusDormant`、`blindspot.Reservoir`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片实现 `nerv` 的 **丘脑层（`internal/runtime/thalamus`）**（100% 纯 Go、零 SQLite 导入、零 `nib` 导入、零 TLA+ 变更），解决多神经监听同一外部信源时的重复轮询配额浪费，并支撑万级休眠规则混部下的亚毫秒事件路由：

1. **多目标虚拟感官合并器（`internal/runtime/thalamus/coalescer.go`）**：
   - 透明实现 `spi.CollectorHost` 接口（`Start`、`Stop`、`Kind() == "thalamus:" + underlying.Kind()`），包裹底层物理 `spi.CollectorHost`；
   - 按 `(Provider, SignalType, Execution, Guarantee, PollInterval, canonicalJSON(ConfigJSON))` 计算确定性 `VirtualSensorKey`（`"vs:" + sha256[:16]`）：当 N 个活跃神经订阅完全相同的信源（如同一 GitHub 仓库或金十快讯流）时，底层仅启动 **1 个物理采集器**，收到 `EventEnvelope` 后扇出至全部活跃订阅者的 `sink`；
   - 引用计数生命周期：`Stop(ctx, subID)` 注销单个订阅者，仅当引用计数归零时停止底层物理采集器；重复 `spec.ID` Fail-Closed 拒绝（`ErrSubscriberAlreadyRunning`）；单订阅者 `sink` 报错经 `errors.Join` 聚合，绝不阻断其他订阅者接收！
2. **亚毫秒混合路由器（`internal/runtime/thalamus/router.go`）**：
   - 维护双层混合索引：**Tier 1 O(1) 精确索引**（`(SignalType, ResourceKey)`）与 **Tier 2 信号类型通配索引**（`SignalType` + 可选大小写不敏感关键字过滤），支持 `RegisterUnit`/`SetUnitStatus`/`UnregisterUnit` 无残留更新；
   - `Route(ev protocol.EventEnvelope) RouteResult` 返回去重且字典序稳定的 `ActiveUnitIDs`、`WakeDormantUnitIDs`（命中 `DORMANT` 单元的被动唤醒锚点）与 `Matched bool`；未命中任何规则的野生信号通过 `RouteAndSample(ctx, ev, reservoir)` 零阻塞送入 `055` 盲区蓄水池！

- **绝对禁止事项**：
  - **严禁**在持 `sync.Mutex` 期间调用底层 `underlying.Start`/`Stop` 或任何接受 `ctx` 的 `sink`/Store 调用（严守 `no_ctx_call_under_lock`！）；
  - **严禁**在常规单测中跑超时压测（万级规则吞吐压测放在 `BenchmarkThalamusRouter_10kDormant`，常规单测保持 `< 2s` 满足 `tools/slowtest`！）；
  - **严禁**导入 SQLite、`internal/authz` 或 `nib`。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/runtime/thalamus/coalescer.go` | `thalamus` | `VirtualSensorCoalescer`（实现 `spi.CollectorHost`、规范 JSON 键合并、引用计数启停、故障回滚与并发扇出） |
| Create | `internal/runtime/thalamus/router.go` | `thalamus` | `RouteRule`/`RouteResult`/`HybridRouter`（双层精确/通配索引、`ACTIVE`/`DORMANT` 分流、`RouteAndSample` 盲区桥接） |
| Create | `internal/runtime/thalamus/thalamus_test.go` | `thalamus_test` | 50 单元合并 1 物理采集器、万级休眠规则亚毫秒路由、`BenchmarkThalamusRouter_10kDormant` 与 5 探针对抗矩阵 `TestThalamus_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/runtime/thalamus/coalescer.go`

- 编译期断言：`var _ spi.CollectorHost = (*VirtualSensorCoalescer)(nil)`；`Kind() string` 返回 `"thalamus:" + underlying.Kind()`；冻结哨兵错误 `ErrSubscriberAlreadyRunning`、`ErrCoalescerClosed`；
- `canonicalSensorKey(spec spi.CollectorSpec) (string, error)`：
  - 若 `len(bytes.TrimSpace(spec.ConfigJSON)) == 0` 归一化为 `"{}"`（使 `nil`、`""` 与 `"{}"` 合并为同一虚拟感官！）；非空畸形 JSON 返回错误；
  - 使用 `json.NewDecoder` + `UseNumber()` 解析后经 `json.Marshal` 递归按 key 排序重序列化（既保留精确数字字面量，又保证 `{"a":1,"b":2}` 与 `{"b":2,"a":1}` 等价合并！），对 `(Provider, SignalType, Execution, Guarantee, PollInterval, canonicalConfig)` 取 SHA-256 前 16 位十六进制生成 `vs:<hex>`；
- **零锁内 `ctx` 调用并发控制**：使用容量 1 的 `opSem chan struct{}`（支持 `ctx.Done()`）串行化 `Start`/`Stop`/`Close`，扇出回调 `fanOut(ctx, vsKey, ev)` 仅在短 `mu.RLock()` 内拷贝当前订阅者 `sink` 切片后**立即解锁**再逐一投递，任一 `sink` 报错以 `errors.Join` 聚合返回，绝不互相阻断；
- **严格准入、幂等与关闭语义**：
  - `Start(ctx, spec, sink)`：前置校验 `ctx.Err()`、`spec.Validate()`、非 nil `sink`、未关闭（否则 `ErrCoalescerClosed`）且 **`spec.ID` 尚未登记（否则返回 `ErrSubscriberAlreadyRunning`，绝不重复递增 `refCount`！）**；若该 `vsKey` 尚无物理采集器，先调用 `underlying.Start(ctx, virtualSpec, fanOut)`（失败不登记该订阅者，零脏引用残留）；
  - `Stop(ctx, specID)`：幂等，仅当最后一个订阅者移除时调用 `underlying.Stop(ctx, vsKey)`；
  - `Close(ctx)`：标记关闭、清空内部映射、遍历所有活跃虚拟感官调用 `underlying.Stop(ctx, vsKey)`（`errors.Join` 聚合错误），并仅当底层实现 `interface{ Close(context.Context) error }` 时通过类型断言可选委托关闭（严格匹配 `spi.CollectorHost` 3 方法契约！）。

### 3.2 `internal/runtime/thalamus/router.go`

- `RouteRule`：`UnitID string`、`DirPath string`、`SignalType string`、`ResourceKey string`（空表示通配任意 `ResourceKey`）、`Keyword string`（可选子串匹配，注册时预转为小写）、`Status store.UnitStatus`（`ACTIVE` 或 `DORMANT`）；
- `HybridRouter` 内部以 `sync.RWMutex` 保护（**内层值使用切片 `[]RouteRule`，彻底支持同一 `unitID` 在同 `SignalType` 下挂载多条不同关键字规则不互相覆盖！**）：
  - `byUnit map[string][]RouteRule`
  - `exact map[exactKey]map[string][]RouteRule`（`exactKey{SignalType, ResourceKey}` → `unitID -> []RouteRule`）
  - `wild map[string]map[string][]RouteRule`（`SignalType` → `unitID -> []RouteRule`）
- `RegisterUnit(unitID string, status store.UnitStatus, rules []RouteRule) error`：先清理该 `unitID` 旧索引再写入新索引（支持热更新无残留！）；
- `SetUnitStatus(unitID string, status store.UnitStatus)`：原地更新状态并在 `ARCHIVED`/`RESOLVED` 时彻底从索引摘除（零内存泄漏！）；
- `Route(ev protocol.EventEnvelope) RouteResult`：在 `RLock` 内查 `exact[{ev.SignalType, ev.ResourceKey}]` 与 `wild[ev.SignalType]`，对每单元的 `[]RouteRule` 首条命中即短路；`Keyword != ""` 时对 `exact` 与 `wild` 统一做子串匹配（仅当存在候选关键字规则且 `len(ev.Payload) > 0` 时惰性转小写 `ev.Payload` 一次；**当 `len(ev.Payload) == 0` 如 ClaimCheck `PayloadRef` 信封时，无关键字规则正常命中，有关键字规则安全返回不命中、零 panic 且零 `BlobStore` I/O！**），按 `ACTIVE`/`DORMANT` 分别收集并排序去重，万级休眠规则下精确命中 `< 1ms`！
- `RouteAndSample(ctx, ev, reservoir *blindspot.Reservoir) (RouteResult, bool, error)`：先 `Route(ev)`；仅当 `!res.Matched && reservoir != nil` 时在锁外构造 `BlindspotSample`（安全处理空 `ev.Payload`）调用 `reservoir.ObserveUnmatched(ctx, "global", sample)`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/runtime/thalamus/thalamus_test.go`（含 `TestThalamus_Adversarial` 与 `BenchmarkThalamusRouter_10kDormant`，顶部映射 Probe 1–5）：

1. **Probe 1（虚拟感官合并、空/畸形 `ConfigJSON`、重复 `spec.ID` 与引用计数释放）**：
   - 50 个单元以键序不同的等价 `ConfigJSON`（`{"repo":"a","org":"b"}` vs `{"org":"b","repo":"a"}`）调用 `Coalescer.Start` → 断言底层物理 `Start` 仅调用 **1 次**；验证 `nil`/`""`/`"{}"` `ConfigJSON` 等价合并、非法 JSON 报错、重复 `spec.ID` 返回 `ErrSubscriberAlreadyRunning` 且 `refCount` 不变；
   - 推送 1 条事件 → 断言全部 50 个 `sink` 均收到该事件（含 1 个报错 `sink` 不阻断其余 49 个！）；
   - 依次 `Stop` 49 个单元断言物理 `Stop` 调用数为 `0`；`Stop` 第 50 个单元断言物理 `Stop` 精准调用 `1` 次。
2. **Probe 2（万级休眠 + 活跃混部亚毫秒路由、同单元多关键字规则与 ClaimCheck 空载荷安全）**：
   - 向 `HybridRouter` 注册 `10,000` 个 `DORMANT` 单元（按不同 `ResourceKey` 分片）与 `500` 个 `ACTIVE` 单元（含单单元在同 `SignalType` 下挂载 2 条不同 `Keyword` 规则验证两者均能命中不被覆盖！）；
   - 投递命中 1 个 `ACTIVE` 与 1 个 `DORMANT` 的事件 → 断言 `Route` 返回精准的 `ActiveUnitIDs` 与 `WakeDormantUnitIDs`（零误唤醒其余 9,999 个休眠单元！），且单次路由耗时 `< 5ms`（在 `BenchmarkThalamusRouter_10kDormant` 验证亚毫秒级吞吐）；
   - 投递 `Payload == nil`（仅含 `PayloadRef`）的 ClaimCheck 信封 → 断言无关键字规则正常命中、有关键字规则安全返回不命中零 panic。
3. **Probe 3（未命中野生信号自动落入盲区蓄水池）**：
   - 投递未命中任何规则的野生事件经 `RouteAndSample` → 断言 `Matched == false` 且 `blindspot.Reservoir` `SeenCount == 1`；命中规则的事件绝不进入盲区蓄水池。
4. **Probe 4（热更新重注册、终态摘除与物理启动失败回滚）**：
   - `SetUnitStatus(unitID, UnitStatusResolved)` 后断言该单元彻底从 `exact`/`wild` 索引摘除零泄漏；`underlying.Start` 报错时断言 `Coalescer` 零脏引用残留且下一次重试可成功。
5. **Probe 5（并发 `-race`、零禁导与全局门禁收口）**：
   - 并发执行 `Start`/`Stop`/`fanOut` 与 `RegisterUnit`/`Route` 在 `-race` 下零竞态；断言零导入 SQLite/`internal/authz`/`nib`；执行 `go run ./scripts/check-go-quality.go --full`，确认 `no_ctx_call_under_lock`、四大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
