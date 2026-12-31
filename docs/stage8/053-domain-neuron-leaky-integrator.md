# 分片 053：`internal/actor/neuron/domain` 正负双通道半格与最小时间锚点漏水积分内核

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.1 & §5.4 & §6.1、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md) 以及 [../stage2/018-domain-reflex-guard-kernel.md](../stage2/018-domain-reflex-guard-kernel.md)。
> **前置依赖**：Stage 1（`002` `internal/protocol` 与 `tools/hookspurity`）。本分片仅导入 Go 标准库 + `internal/protocol`（**严禁导入 `internal/spi`/`context`/`time.Now()`** 以 100% 通过 `tools/hookspurity` `HP001`–`HP005`！）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建 `NeuronActor` 的纯内存确定性 Speed 0 漏水积分领域内核 `internal/actor/neuron/domain`（受 `tools/hookspurity` `HP001`–`HP005` 100% 静态守护），严格实现 v2.3 §2.1 与 §5.4 的数学收敛契约：

1. **正负双通道半格与统一证据时间锚点（`EvidenceEntry`）**：
   - 同一 `EvidenceKey` 分别维护最大正向支持度 `MaxPos >= 0`（`w+`）与最大负向抑制/辟谣度 `MaxNeg >= 0`（`w-`），净贡献 `net = MaxPos - MaxNeg`（彻底防止正向 `max` 吞掉后到的官方辟谣负权重！）；
   - 绑定该证据组的最小逻辑时间锚点 `AnchorAt = min(τ)`（以事件 `OccurredAt` 优先，缺省回退 `ObservedAt`），任一乱序晚到的更早时间戳都会将 `AnchorAt` 单调拉早至 `min`，确保全排列下锚点唯一收敛！
2. **惰性指数折现与任意乱序 100% 数学收敛（`ComputePotential`）**：
   - 给定 `DecayHalfLife`（`<= 0` 时不衰减，`λ = 0`；`> 0` 时 `λ = math.Ln2 / halfLifeSeconds`）与逻辑时刻 `logicalNow`：
     - 每条证据折现贡献为 `(MaxPos - MaxNeg) * math.Exp(-λ * max(0, logicalNow.Sub(AnchorAt).Seconds()))`；
     - 电位 `Potential = Σ contribution_g`（求和按 `EvidenceKey` 字典序确定性累加，消除浮点加法结合律误差！）；
   - 严格拦截 `NaN` / `±Inf` 权重与零值 `logicalNow`，并提供有界窗口 GC（超过 `MaxEvidenceEntries` 默认 `512` 条时按最旧 `AnchorAt` 淘汰，保证单 Actor 状态有界）。
3. **阈值激发、`cooldown` 仅节流行动不静音感知与 Top-K 证据血缘（`ApplyEvidence` + `OnRevoke`）**：
   - 当未撤权、当前 `Potential >= Threshold` 且不在 `CooldownMuteFor` 不应期内时，返回 `NeuronDecisionFire`（附带按折现贡献绝对值降序 `(math.Abs(contrib) DESC, EvidenceKey ASC)` 排列的 Top-K 非零证据血缘 `TopEvidence`，使强烈辟谣负证据同样清晰可见！）并更新 `LastFiredAt = &now`；
   - **铁律**：处于 `CooldownMuteFor` 期间或已撤权时，新到达的非零正/负证据**仍 100% 吸收更新双通道半格与 `AnchorAt`**，仅返回 `NeuronDecisionSuppressedCooldown` 或 `NeuronDecisionRevoked` 抑制 `emit` 动作，绝不丢弃任何证据！

- **绝对禁止事项**：
  - **严禁**调用 `time.Now()`、随机数、goroutine/channel/`sync`（`HP001`）、可变包级 `var`（`HP003`，仅允许哨兵错误）、`IngestedAt`（`HP004`）或导入 `internal/spi`/`context`/`database/sql`/`nib`（本包仅需 Go 标准库！）；
  - **严禁**使用指针接收者修改输入 `NeuronState`（`HP005`，全部纯函数值语义 + `Clone()` 深拷贝隔离）；
  - **严禁**按无序 Go `map` 迭代顺序累加浮点电位（必须先对 `EvidenceKey` 切片排序保证跨平台位级确定性！）。

---

## 2. 精确文件清单（共 2 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/actor/neuron/domain/neuron.go` | `domain` | `NeuronConfig`/`EvidenceEntry`/`NeuronState`/`EvidenceInput`/`NeuronDecision`、`ApplyEvidence`、`ComputePotential`、`TopKEvidence`、`OnRevoke` 与 `Clone` |
| Create | `internal/actor/neuron/domain/neuron_test.go` | `domain_test` | 24 种乱序全排列收敛、辟谣负权重吸收、`cooldown` 不丢证据、浮点排序确定性与 5 探针对抗矩阵 `TestNeuronDomain_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 核心数据类型（`internal/actor/neuron/domain/neuron.go`）

```go
type NeuronDecisionKind string
const (
    NeuronDecisionNone               NeuronDecisionKind = "NONE"
    NeuronDecisionFire               NeuronDecisionKind = "FIRE"
    NeuronDecisionSuppressedCooldown NeuronDecisionKind = "SUPPRESSED_COOLDOWN"
    NeuronDecisionRevoked            NeuronDecisionKind = "REVOKED"
)

type NeuronConfig struct {
    Threshold          float64       `json:"threshold"`
    DecayHalfLife      time.Duration `json:"decay_half_life,omitempty"`
    CooldownMuteFor    time.Duration `json:"cooldown_mute_for,omitempty"`
    MaxEvidenceEntries int           `json:"max_evidence_entries,omitempty"` // 默认 512
    TopK               int           `json:"top_k,omitempty"`                // 默认 8
}

type EvidenceEntry struct {
    EvidenceKey string    `json:"evidence_key"`
    MaxPos      float64   `json:"max_pos"`
    MaxNeg      float64   `json:"max_neg"`
    AnchorAt    time.Time `json:"anchor_at"`
    Source      string    `json:"source,omitempty"`
}

type EvidenceInput struct {
    EvidenceKey string    `json:"evidence_key"`
    Weight      float64   `json:"weight"` // >0 正向支持，<0 负向抑制/辟谣，==0 视作无操作
    AnchorAt    time.Time `json:"anchor_at"`
    Source      string    `json:"source,omitempty"`
}

type EvidenceLineage struct {
    EvidenceKey  string    `json:"evidence_key"`
    MaxPos       float64   `json:"max_pos"`
    MaxNeg       float64   `json:"max_neg"`
    AnchorAt     time.Time `json:"anchor_at"`
    Contribution float64   `json:"contribution"` // 折现后净贡献（可正可负）
    Source       string    `json:"source,omitempty"`
}

type NeuronDecision struct {
    Kind              NeuronDecisionKind `json:"kind"`
    Potential         float64            `json:"potential"`
    CooldownRemaining time.Duration      `json:"cooldown_remaining,omitempty"`
    TopEvidence       []EvidenceLineage  `json:"top_evidence,omitempty"`
}

type NeuronState struct {
    Evidence        map[string]EvidenceEntry `json:"evidence,omitempty"`
    LastFiredAt     *time.Time               `json:"last_fired_at,omitempty"`
    SuppressedCount uint64                   `json:"suppressed_count,omitempty"`
    Revoked         bool                     `json:"revoked,omitempty"`
    AuthzEpoch      uint64                   `json:"authz_epoch,omitempty"`
    UpdatedAt       *time.Time               `json:"updated_at,omitempty"`
}
```

### 3.2 纯函数归约、只读查询与确定性约束

- **冻结导出签名（全部值接收者，100% 满足 `HP005`）**：
  - `(cfg NeuronConfig) Validate() error`：要求 `Threshold > 0 && !NaN && !Inf`、`DecayHalfLife >= 0`、`CooldownMuteFor >= 0`、**`MaxEvidenceEntries >= 0`**（`0` 取默认 `512`）、**`TopK >= 0`**（`0` 取默认 `8`）；
  - `(st NeuronState) Clone() NeuronState`：深拷贝 `Evidence` map 与 `LastFiredAt`/`UpdatedAt` 指针；
  - `ComputePotential(st NeuronState, cfg NeuronConfig, logicalNow time.Time) (float64, error)`：校验 `cfg.Validate()` 与 `!logicalNow.IsZero()`，按 `EvidenceKey` 字典序确定性折现累加返回当前电位（只读不改状态，供 `054` 与 `058` WebUI 实时查询！）；
  - `TopKEvidence(st NeuronState, cfg NeuronConfig, logicalNow time.Time) ([]EvidenceLineage, error)`：校验同上，过滤 `contrib == 0` 的抵消项，按 `(math.Abs(contrib) DESC, EvidenceKey ASC)` 截取前 `effectiveTopK` 条血缘（只读不改状态！）；
  - `ApplyEvidence(st NeuronState, cfg NeuronConfig, in EvidenceInput, logicalNow time.Time) (NeuronState, NeuronDecision, error)`：
    1. 校验 `cfg.Validate()`、`!logicalNow.IsZero()`、`strings.TrimSpace(in.EvidenceKey) != ""`、`!math.IsNaN(in.Weight) && !math.IsInf(in.Weight, 0)`、`!in.AnchorAt.IsZero()`；`now := logicalNow.UTC().Truncate(time.Microsecond)`；
    2. `next := st.Clone()`（若 `next.Evidence == nil` 初始化 map）；
    3. **`in.Weight == 0` 严格无操作（防零权重事件污染/提前淘汰/拉早锚点！）**：不写入或修改 `next.Evidence`、不改动 `AnchorAt` 与 `UpdatedAt`，直接计算当前 `Potential` 与 `TopEvidence`，若 `next.Revoked` 返回 `NeuronDecisionRevoked`，否则返回 `NeuronDecisionNone`；
    4. **双通道半格合流（对所有 `in.Weight != 0` 无条件执行，即使 `Revoked` 或处于 `Cooldown`！）**：
       - 取出已有 `entry`（或新建）；`inAnchor := in.AnchorAt.UTC().Truncate(time.Microsecond)`；
       - `if in.Weight > 0 && in.Weight > entry.MaxPos { entry.MaxPos = in.Weight }`；
       - `if in.Weight < 0 && -in.Weight > entry.MaxNeg { entry.MaxNeg = -in.Weight }`；
       - **可交换确定性 `AnchorAt` 与 `Source` 合流**：若 `!exists || inAnchor.Before(entry.AnchorAt)` 则更新 `entry.AnchorAt = inAnchor` 且采用 `in.Source`；若 `inAnchor.Equal(entry.AnchorAt)` 且 `in.Source != ""` 且（`entry.Source == "" || in.Source < entry.Source`）则更新 `entry.Source = in.Source`（保证任意排列 `Source` 同样 100% 收敛！）；
       - **循环有界裁剪**：`for len(next.Evidence) > maxEntries` 按 `(AnchorAt.UTC() ASC, EvidenceKey ASC)` 确定性淘汰最旧条目（若新到达条目的 `AnchorAt` 早于全部既有 `maxEntries` 条记录，按此规则立即确定性淘汰，保持全局最新 `maxEntries` 窗口收敛！）；
       - 写入 `next.UpdatedAt = &now`；
    5. **确定性电位计算**：调用 `ComputePotential` 与 `TopKEvidence`；
    6. **裁决分支**：
       - `next.Revoked` → 返回 `NeuronDecision{Kind: NeuronDecisionRevoked, Potential: potential, TopEvidence: topK}`；
       - `potential < cfg.Threshold` → 返回 `NeuronDecision{Kind: NeuronDecisionNone, Potential: potential, TopEvidence: topK}`；
       - `LastFiredAt != nil && cfg.CooldownMuteFor > 0`：计算 `elapsed := now.Sub(LastFiredAt.UTC())`；若 `elapsed < 0`（时钟回拨 Fail-Closed，钳位 `CooldownRemaining = cfg.CooldownMuteFor`！）或 `elapsed < cfg.CooldownMuteFor`（`CooldownRemaining = cfg.CooldownMuteFor - elapsed`）→ `next.SuppressedCount++`，返回 `NeuronDecision{Kind: NeuronDecisionSuppressedCooldown, Potential: potential, CooldownRemaining: ..., TopEvidence: topK}`；
       - 否则置 `next.LastFiredAt = &now`，返回 `NeuronDecision{Kind: NeuronDecisionFire, Potential: potential, TopEvidence: topK}`；
  - `OnRevoke(st NeuronState, newAuthzEpoch uint64, logicalNow time.Time) (NeuronState, error)`：校验 `!logicalNow.IsZero()` 与 `newAuthzEpoch >= st.AuthzEpoch`（拒绝零时间与 epoch 回退），归一化 `now := logicalNow.UTC().Truncate(time.Microsecond)`，置 `next.Revoked = true`、`next.AuthzEpoch = newAuthzEpoch`、`next.UpdatedAt = &now`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`internal/actor/neuron/domain/neuron_test.go`（含 `TestNeuronDomain_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（4 事件 24 种全排列 100% 数学收敛 + 辟谣吸收 + `Weight == 0` 零污染）**：
   - 构造 4 条事件（含 2 条同 `EvidenceKey` 不同 `Source` 的正面快讯 `+0.9` 与后发官方辟谣 `-0.9`、以及 2 条其他线索 `+0.5`/`-0.6`），遍历全部 `4! = 24` 种到达顺序后调用只读 `ComputePotential` 与 `TopKEvidence`：断言 24 种排列的 `Potential`、`MaxPos`/`MaxNeg`、`AnchorAt`、`Source` 完全一致，强辟谣负证据可见于 `TopKEvidence`，且额外投入 `Weight == 0` 事件零污染 `Evidence`/`AnchorAt`；
2. **Probe 2（`cooldown` 仅节流行动、绝不静音感知 + 时钟回拨钳位）**：
   - 首次达阈值触发 `NeuronDecisionFire` 后，在 `CooldownMuteFor` 窗口内持续投递新证据（正权重与负权重）：断言返回 `NeuronDecisionSuppressedCooldown`、`SuppressedCount` 递增，且 **`next.Evidence` 完整吸收所有新证据**；时钟回拨 `elapsed < 0` Fail-Closed 抑制且 `CooldownRemaining == cfg.CooldownMuteFor`；到期后达阈值正常再次触发 `NeuronDecisionFire`。
3. **Probe 3（撤权零激发仍吸收证据 + `OnRevoke` 零时间/`AuthzEpoch` 回退拦截）**：
   - `OnRevoke` 校验零值 `logicalNow` 报错、校验 `UpdatedAt` 写入；`OnRevoke` 后投递超高权重 `+10.0` 返回 `NeuronDecisionRevoked`（零激发）但 `next.Evidence` 仍记录该证据；`OnRevoke` 传入小于当前 `AuthzEpoch` 的值报错。
4. **Probe 4（`NaN`/`±Inf`、非法配置、满窗更旧锚点即时淘汰与 `Clone()` 深拷贝隔离）**：
   - `Weight = NaN/+Inf/-Inf`、`Threshold <= 0`、`MaxEvidenceEntries < 0`、`TopK < 0`、零值 `logicalNow` 全部 Fail-Closed 报错；写入 `600` 条不同 `EvidenceKey` 断言按 `(AnchorAt, EvidenceKey)` 确定性裁剪至 `MaxEvidenceEntries (512)`，再投递 1 条比全部 512 条更旧的条目断言立即确定性淘汰；修改 `Clone()` 副本不影响原状态。
5. **Probe 5（`hookspurity` 0 告警与全局门禁收口）**：
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 **`tools/hookspurity`（`HP001`–`HP005`，零 `time.Now()`、零 `internal/spi` 导入）**、零 `nib` 与全部单测 `< 30s` 全绿通过。
