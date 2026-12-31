# 阶段八（Stage 8）开发总纲：`NeuronActor` 弱信号积分、观察生命周期、丘脑路由与 `erya`/`r42` 联动（Step 6）

> **面向开发 Agent 的强制阅读说明**：
> Stage 8 包含 **7 个按序递进的微切片（`053`–`059`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的 **Step 6（`NeuronActor` 弱信号漏水积分 + TLA+ 形式化证明 + 观察目标 `Active/Dormant/Resolved` 生命周期 + 盲区蓄水池采样 + 丘脑多目标虚拟感官合并与亚毫秒混合路由 + `erya`/`r42` 纯网络 API 联动，仍 100% 零 `nib`、数据库无关）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲、对应编号的分片蓝图以及 [docs/architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §5.4 & §6.2**，严守以下四条铁律：
> 1. **纯 Speed 0 数学收敛与 `hookspurity` 0 告警**：`internal/actor/neuron/domain` 严禁调用 `time.Now()` 或导入 `internal/spi`/`context`，正负双通道半格 + `EvidenceKey` 最小时间锚点指数折现必须在任意乱序排列下 100% 数学收敛，且 `cooldown` 仅节流 `emit` 动作、绝不丢弃并发到达的新证据；
> 2. **TLA+ 隔离与缓存跳过**：仅 `054` 修改 `contracts/actors/neuron_spec.go` 并经 `scripts/verify-tla.go --write` 将第四大证明 `Neuron.tla` 锁定至 `verification/tla/generated/proofs.lock.json`；其余切片 `G = 0`，热态全量门禁保持四大 TLA+ 证明 **0s 跳过**；
> 3. **100% 数据库无关与零 `nib` 核心**：仅依赖 `internal/store.Store`，严禁硬编码 SQLite 或导入 `nib`（`adapters/nib/` 留给最后一步 Step 7 / Stage 9）；
> 4. **万级规则性能预算**：丘脑混合路由压测放入 `Benchmark*`，常规单测保持 `< 30s` 全绿且遵守 `tools/slowtest` 单测时长门禁。

---

## 1. Stage 8 边界（做什么 vs 绝对不做什么）

- **Stage 8 目标**：
  1. **`neuron` 漏水积分纯领域内核（`053`）**：正负双通道半格（`MaxPos`/`MaxNeg` 防正面 `max` 吞掉辟谣负权重）、`EvidenceKey` 最小时间锚点 `τ_g = min(τ)` 惰性指数衰减、Top-K 证据血缘与 `cooldown` 仅节流行动不静音感知；
  2. **`NeuronActor` Model-First 规约与 TLA+ 证明（`054`）**：经 `tools/specgen` 同源生成 Go Actor 与 `Neuron.tla`，锁定至 `proofs.lock.json` 并配负控变异测试；
  3. **观察目标三态生命周期与盲区蓄水池采样（`055`）**：`Active`/`Dormant`/`Resolved` 状态流转（`Dormant` 自动释放付费轮询并冻结 `timeout`，由 `erya_context_linked` 或被动事件零成本唤醒）+ 有界确定性 Algorithm R 盲区蓄水池采样；
  4. **丘脑虚拟感官合并与亚毫秒混合路由（`056`）**：多单元共享相同配置的虚拟采集器（引用计数，休眠/卸载自动释放）+ O(1) 精确键与谓词混合路由，支撑万级休眠规则混部；
  5. **`providers/erya` 与 `providers/r42` 纯网络 API 插件（`057`）**：实现 `erya_context_linked` / `erya_record_observation` 与 `r42_new_research`（幂等 + `Reconcile`），100% 基于 `httptest` 零公网请求；
  6. **引擎接线与 WebUI / Step 6 全链路 E2E（`058`–`059`）**：`058` 完成 `replay` + `Engine` 对 `NeuronActor`/丘脑路由/盲区的接线；`059` 交付权限裁剪 REST、WebUI 电位/盲区视图、`cmd/nerv` 装配与 Step 6 全链路 E2E（7×24 突发新闻→`erya` 持续更图含辟谣 + `r42` 冷却唤醒 + 虚拟感官合并 + 4 大 TLA+ 0s 跳过）。
- **Stage 8 严禁触碰的范围（Out of Scope）**：
  - 不实现 `adapters/nib/`、`NibCollectorHost`/`NibActionRunner`、`nib_go_eval`/`nib_rust_eval` 或本地 GPU/ONNX 推理（留给 Step 7 / Stage 9）。

---

## 2. Stage 8 统一源码目录布局

```text
nerv/
├── contracts/actors/neuron_spec.go         # [054] //nerv:actor Neuron Model-First 规约
├── verification/tla/generated/             # [054] Neuron.{tla,cfg} + proofs.lock.json 更新
├── internal/
│   ├── actor/
│   │   ├── neuron/domain/neuron.go         # [053] 正负双通道半格 + 最小时间锚点指数折现（hookspurity 0 告警）
│   │   └── gen/neuron/                     # [054] specgen 生成 NeuronActor + 适配器 + formal/负控测试
│   ├── store/                              # [055] UnitStatusDormant/Resolved 与 storetest 一致性扩展
│   ├── runtime/
│   │   ├── blindspot/reservoir.go          # [055] 有界确定性 Algorithm R 盲区蓄水池采样与持久化
│   │   ├── thalamus/router.go              # [056] 多目标虚拟感官合并 + 亚毫秒混合路由 + 10k 基准
│   │   └── engine/
│   │       ├── lifecycle.go                # [055, 058] Active/Dormant/Resolved 休眠释放与被动唤醒
│   │       └── neuron_wire.go              # [058] Engine 接入 NeuronActor、Thalamus 与 Blindspot
│   ├── server/neuron_handlers.go           # [059] /api/v1/units/{id}/neurons、/lifecycle 与 /blindspot/samples
│   └── cli/
│       ├── root.go & server.go             # [059] 注册 erya/r42 Provider 与 Coalescer/Thalamus/Blindspot 装配
│       └── step6_e2e_test.go               # [059] Step 6 突发新闻→erya/r42 + Dormant 唤醒全链路 E2E
├── providers/
│   ├── erya/                               # [057] erya_context_linked + erya_record_observation
│   └── r42/                                # [057] r42_new_research (reconcilable)
└── web/src/components/NeuronBlindspotPanel.vue # [059] neuron 脉冲电位 (0.72/1.00) 与盲区巡检视图
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S053["053: neuron/domain 双通道半格积分<br/>(SWU = 11)"] --> S054["054: NeuronActor specgen + TLA+<br/>(SWU = 12, G=2)"]
    S054 --> S058["058: replay/Engine Neuron 与丘脑接线<br/>(SWU = 11)"]
    S055["055: 观察生命周期 + 盲区蓄水池<br/>(SWU = 11)"] --> S056["056: 丘脑虚拟感官合并与混合路由<br/>(SWU = 12)"]
    S056 --> S058
    S057["057: providers/erya & providers/r42<br/>(SWU = 11)"] --> S059["059: REST/WebUI 电位盲区 + Step 6 E2E<br/>(SWU = 11)"]
    S058 --> S059
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`053`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (24 种乱序全排列收敛、辟谣吸收、`cooldown` 不丢证据与 `hookspurity` 0 告警) |
| **`054`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (`specgen` 双端生成 + 真实 TLC 锁定 `Neuron.tla` + 负控变异测试) |
| **`055`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`storetest` 三态一致性、`Dormant` 释放采集器/冻结 `timeout` 与 Algorithm R 蓄水池) |
| **`056`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (虚拟感官引用计数合并、亚毫秒混合路由 + `BenchmarkThalamusRouter_10kDormant`) |
| **`057`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` `erya` 持续更图/关联唤醒 + `r42` 幂等提交与只读 `Reconcile`) |
| **`058`** | 3 | 3 | 1 | 4 | 0 | **11** | M | Tier 1 (`replay` `Neurons` 求值、`NeuronActor` Outbox 冷重启回水、无递归被动唤醒与路由同步) |
| **`059`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`ResponseRecorder` 权限门禁 + Vitest 电位/盲区组件 + Step 6 新闻→`erya`/`r42` + 4 大 TLA+ 0s 跳过) |
