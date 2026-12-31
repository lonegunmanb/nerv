# nerv 架构设计文档（v2.3 立项实施版：零 nib 耦合先行与无人值守工厂快启路线）

**版本状态**：v2.3 立项实施版（2026-12-19，已对齐 [lonegunmanb/sofa](https://github.com/lonegunmanb/sofa) main@ff00039 真实 HTTP Run 接口，新增运行时三大 SPI 解耦层实现核心 `go.mod` 零 `nib` 依赖启动，并重构为“三步最快点亮 nerv + sofa 无人值守黑灯工厂”实施路线）

## 1. nerv 是什么：生态位与职责红线

在 `The-Machine-Explained.pdf` 所定义的长期自主机器（The Machine）体系中，系统承接的不是单次对话问答，而是跨数周乃至数月的持续目标委托。现有的 [sofa](https://github.com/lonegunmanb/sofa)（软件黑灯工厂）、[r42](https://github.com/lonegunmanb/r42)（证据驱动研究实验室）以及正在通过 Stage 13 独立解耦的分布式工作面 `nib`，均属于“任务创建后运行、抵达终态即退出”的**有穷执行系统**。

**`nerv` 是 The Machine 的自主神经系统与持续感知控制面**：即使决策主脑 `Cortex` 连续休眠一个月，`nerv` 依然能在零重型大模型常驻开销下 7×24 小时观察外部世界、归并异步乱序事实、盯住时间承诺、积分弱信号线索，并在满足 `Constitution` 授权门禁时自动触发确定性响应，或按需唤醒 `Cortex`、`r42`、`sofa` 与更新世界模型 `erya`（尔雅，原代号 `Atlas`）。

### 1.1 The Machine 核心组件分工矩阵

| 组件 | 体系角色 | 生命周期与控制形态 | 共享集群身份 | 核心职责与边界 |
| :--- | :--- | :--- | :--- | :--- |
| **nib** | 共享分布式执行底座 | 单次或常驻 `TaskSpec` 租约、检查点与故障恢复 | 零 HCL、零 DAG、零业务语义的独立工作面 | 算力/GPU/污点调度、沙箱隔离、执行器握手、恢复策略执行与 `nib/blob` 制品托管 |
| **nerv** | 自主神经系统 | 无穷事件流、半格事实门控、状态超时守卫与脉冲积分 | 上层感知控制面（`OwnerRef.Namespace = "nerv"`） | 信号采集与归一化、乱序事实归并、超时监控、初级概率判别、条件门控与受控动作触发 |
| **erya** | 世界模型与信念库（原 `Atlas`） | 持久本体、证据图谱、版本化信念修正与关联发现 | 状态与知识底座 | 沉淀经核实的外部事实、实体关系与撤回/辟谣状态，并在发现新关联时向 `nerv` 回灌重评信号 |
| **sofa** | 自动化软件生产工厂 | 有穷 DAG（编码 → 门禁 → 独立 QC/仲裁 → 合并） | 上层软件控制面（`OwnerRef.Namespace = "sofa"`） | 承接 Bug 修复、特性研发以及 `nerv-provider-*` 新插件的自动编码与合规测试 |
| **r42** | 证据研究与调查平台 | 有穷分阶段工作流（多源采集 → 闭卷事实卡 → 覆盖度质检） | 上层研究控制面（`OwnerRef.Namespace = "r42"`） | 承接开放问题深研与传闻核查，产出绑定一手信源引用的结构化证据结论 |
| **Cortex / Forecast** | 目标主脑与预测校准器 | 按需唤醒的目标规划、预算分配与情景推演 | 战略决策层 | 制定长期目标、审批越权决策、校准现实世界结果预测概率，下发或休眠 `.nerv.hcl` 感知规则 |

### 1.2 严守“神经传导而非业务主脑”的红线

- **`nerv` 负责**：持续信号接入、幂等去重、跨源乱序事实门控（`gate`）、状态持续超时报警（`timeout`）、多源弱迹象漏水积分（`neuron`）、单跳只读上下文补齐（`task`），以及在 `Constitution` 授权范围内触发原子外部副作用（`reflex`）。
- **`nerv` 绝不越界**：
  1. 不承担跨项目资金预算与战略优先级裁决（归 `Forecast` + `Cortex`）；
  2. 不混淆**文本语义解释概率**（由 `nerv` 内的 `judge` / [TypeSafe System One Jev](https://typesafe.ai/blog/introducing-system-one-models-and-jev) 负责，如“这封邮件有 92% 概率在报延期”）与**现实世界结果预测概率**（由 `Forecast` 负责，如“该供应商下月违约概率为 35%”）；
  3. 不演化为包含多步循环修订与复杂 DAG 编排的第二个 `sofa` 或 `r42`。

## 2. 核心架构决策与语言模型（v2.2 定稿）

### 2.1 按“操作性质”定义的三速执行体系

速度只是延迟表象，决定物理执行位置的是操作的**确定性、外部网络依赖与写副作用性质**：

| 维度 | Speed 0：确定性状态内核 | Speed 1：无副作用异步判断层 | Speed 2：隔离任务与外部操作层 |
| :--- | :--- | :--- | :--- |
| **核心性质** | 纯内存确定性状态归约与精确路由 | 无业务写副作用的概率判别与向量编码 | 需沙箱隔离的常驻采集、只读短任务或外部写操作 |
| **典型延迟** | `< 5ms` | `70ms – 500ms` | `1s – 数分钟`（常驻采集器除外） |
| **外部网络 I/O** | **严禁**（且严禁调用 `time.Now()`） | 受控允许（须通过 `Constitution` 数据出境校验） | 允许（按沙箱与 `SecretRef` 作用域隔离） |
| **业务写副作用** | **严禁**（仅原子写本 Actor 状态与本地 Outbox） | **严禁** | 按 `Constitution` 授权与插件幂等档位执行 |
| **有效性围栏** | 半格单调归并与对象单调版本栅栏 | 六元组因果信封 + 提交前三级 `require` 重验 | 六元组因果信封 + 提交前三级 `require` 重验 |
| **物理执行位置** | `nerv` Dapr Actor 内核 | `nerv` 锁外异步评估池 / 本地推理服务 | `nib` 共享/专机 Worker 池（`nib/client` 驱动） |

两条核心工程推论：

- **确定性规则 100% 离线可用**：Maintainer 口令、CI 状态汇合、状态超时报警、预算熔断与权限撤回等确定性通路直通 Speed 0，不经过 `Jev` 或向量编码；即使外部模型服务完全断网，确定性自动化规则仍 100% 正常运转。
- **零 `time.Now()` 与确定性重放（`ReplayHarness`）**：所有 Speed 0 Actor 归约函数纯依赖事件信封中的 `observed_at` 与调度器注入的逻辑时钟 Tick，支持将数月线上真实信号流以千倍速在本地单进程确定性回放验收。回放器维护独立的单调逻辑时钟与录制投递序列 `(SeqNo, LogicalNow)`，**不假设跨分布式采集器的 `ObservedAt` 天然单调递增**。

### 2.2 `4 + 3` 类 Terraform 双层原语架构（基于 `golden`）

为彻底消除自定义命令式语法噪音并与 [golden](https://github.com/lonegunmanb/golden) 的 HCL 块注册机制 1:1 对齐，`nerv` v2.2 将核心原语切分为**四大外部插件块（双标签）**与**三大内核运算块（单标签）**：

#### 一、四大外部插件扩展块（双标签：`<block> "<provider>_<type>" "<name>"`）

所有与外部世界交互的能力均通过 `nerv-provider-<provider>` 插件扩展，遵循 Terraform 类型前缀自动绑定对应 `provider "<provider>"` 的惯例（仅在多账号别名时显式指定 `provider = provider.<name>.<alias>`），由插件提供强类型 HCL Schema：

| 插件块类型 | 生命周期类型 | 角色定位与核心约束 |
| :--- | :--- | :--- |
| **`signal "<type>" "<name>"`** | `Event<T>` | **感知输入源**。由插件内部负责物理采集通道合并及三类投递承诺（离散事件 Event / 状态快照 State Snapshot / 高频采样 Sample），自动过滤经可信身份核验的 `self_origin` 回声；大于 `4 KiB` 的原始载荷自动通过 Claim-Check 卸载至 `nib/blob`。 |
| **`judge "<type>" "<name>"`** | `Result<T>` | **Speed 1 初级语义判别器**（如 `typesafe_noul`、`typesafe_choice`、本地 ONNX 分类器）。强制锁定精确模型快照版本；针对可能同时命中 0..N 个独立假设的场景，优先采用**并行独立 `Noul` 概率问题**而非强行互斥的 `Choice`。面向 HCL 严格区分 `ProbAnswer`（`[0, 1]` 二元概率）、`ClassAnswer`（离散类别分布）与 `ScoreAnswer`（细分为带等级分布与置信度的有序量表分与无界连续标量分），必须通过 `prob_above`、`band_noul` 或 `match_answer` 显式拆包。底层结果信封显式分离五种状态：**正常推理结果（含 0.5 模糊值）、`Abstain`（主动拒判）、`Timeout`、`Error`、`Stale`（返回时输入已过期）**，并旁路记录耗时与成本供后续 `Cortex` Consolidation 影子双跑（`shadow`）对账。 |
| **`task "<type>" "<name>"`** | `Result<T>` | **Speed 2 受限单跳只读短任务**（硬超时 `<= 120s`，禁止内部循环与外部写副作用），用于在触发动作前拉取完整上下文（如 PR Diff、全楼评论）或加载 Skill 起草结构化入参。 |
| **`reflex "<type>" "<name>"`** | 持久化动作回执 `Event<T>` | **Speed 2 原子外部副作用动作**（对应 Terraform 的 `resource`）。内核仅保留 `on`、`when`、`require`、`provider` 四个元参数，其余业务属性直接由插件 Schema 强类型校验（彻底废除弱类型 `params = {...}` 字典）；操作幂等档位（`idempotent` / `reconcilable` / `non_replayable`）由插件类型元数据直接声明。 |

#### 二、三大内核状态与时间原语（单标签：`<block> "<name>"`）

三大有状态原语 100% 由 `nerv` 核心引擎执行，零外部插件依赖，分别回答三个正交问题：

| 内核原语 | 核心隐喻与职责 | 关键机制与防坑语义 |
| :--- | :--- | :--- |
| **`neuron "<name>"`** | **攒冲动**（近期弱迹象积累够不够多？） | 连续漏水积分器（`State<T>`）：支持 `key_by` 按叙事/线索分片、惰性指数衰减 `decay`、正负权重 `input`、`cooldown` 与多路 `emit`（附带 Top-K 证据血缘）。**正负双通道半格与统一证据锚点指数折现**：同一 `EvidenceKey` 在窗口内分别维护最大正向支持度 `w+` 与最大负向抑制/辟谣度 `w-`（净基准 `c = w+ - w-`，防正向 `max` 吞掉负向辟谣），并绑定该证据组统一的最小时间锚点 `τ_g = min(τ)` 计算增量折现 `(c_new - c_old) * exp(-λ * max(0, t - τ_g))`。冷却锁仅节流昂贵下游动作，绝不静音感知写入 `erya`；统计类输入须带分母保护（`total >= min_samples && fail_rate >= threshold`）防小样本误触发。 |
| **`gate "<name>"`** | **卡条件**（事实拼图与逻辑门控是否就绪？） | **原 `latch` 升级更名**。分片流式物化视图门控（`State<T>`），内部采用 `on`（输入认领）→ `merge`（连接半格事实归并）→ `derived`（纯确定性多引脚派生）→ `gc`（结案静默回收）四段式结构，数学上免疫任意网络乱序与重复投递。 |
| **`timeout "<name>"`** | **盯超时**（某状态是否持续过久仍未解除？） | **原 `expect` 升级更名**。持久化状态超时器（`State<T>` + `.expired` `Event`）：采用 `while = <State<bool>>` + `after = "<duration>"` + 可选 `repeat_every = "<duration>"` 语义——`while` 为 `true` 期间计时，中途跌回 `false` **当场作废清零**，既消除双重否定，又彻底杜绝“取消事件比启动事件早到”导致的乱序误报警。 |

### 2.3 `gate` 两层半格物化视图、乱序最终状态收敛与中间动作三级风险治理

在分布式邮件网关、轮询采集与跨系统消息流中，事件业务发生顺序与到达 `nerv` 的物理顺序经常颠倒（4 类相关事件即可产生 24 种到达排列）。命令式的阶段覆写（`set = { phase = ... }`）或 `spawn_on` 立案门禁会导致早到证据丢失或状态回退。`gate`（及满足固定锚点线性衰减前提的 `neuron`）在数学上承诺**任意投递顺序下最终事实/电位状态 100% 收敛**，但不伪承诺实时流到达终态前的所有排列产生完全相同的中间瞬态边沿。中间触发统一按动作成本分级治理：（1）廉价可撤销调查允许 `rising` 即时触发；（2）易扰人或中等成本动作通过 `timeout { while = ..., after = "..." }` 状态稳定窗消抖；（3）高危不可逆操作必须结合执行前重读与远端原子条件写入。同时明确 `timeout` 到期仅代表“规定时限内未观测到目标状态解除”，不等同于现实世界绝对未发生。`gate` 通过两层分离保障状态收敛：

- **1. 上半层 `merge`（连接半格 Join-Semilattice 事实层）**：只允许使用满足**交换律、结合律、幂等律**的受控内置合并函数，保证无论消息以何种排列或重复次数到达，收敛出的事实状态完全一致：
  - `max_time(ts...)` / `min_time(ts...)`：记录里程碑最新或最早发生时间；
  - `max(n...)` / `min(n...)`：数值单调极值；
  - `set_union(items...)`：累积已知证据引用（`ArtifactRef`）或关联集合；
  - `latest_by_revision(rev, val)`：针对**可被推翻或撤回的当前状态**（如 PR 当前 `head_sha`、审批结论、运单最新状态）。单调版本 `rev` 必须绑定在具体可替换状态对象 `(object_kind, object_id)` 上（严禁整条 `signal` 管道共用单一序号导致丢弃迟到的独立邮件）；**若出现相同 `rev` 但有效载荷摘要不一致，运行时确定性将其标记为 `conflict` 异常态并阻断放行**。
- **2. 下半层 `derived`（多引脚逻辑门派生层）**：基于 `merge` 槽位进行纯确定性布尔与表达式计算，支持 Kleene 三值逻辑（`null` 代表未知证据，避免证据未齐时提前得出错误结论），向外暴露一根或多根布尔状态引脚（如 `ready`、`awaiting_waybill`、`transit_blocked`、`resolved`）。
- **3. 结案豁免与生命周期回收（`gc { when, idle_for }`）**：未满足结案条件（`when == false`）的活跃跟进实例**永久豁免 TTL 驱逐**（即使海运异常单静默 45 天也不会丢失状态）；当 `when == true` 结案后，实例仍静默保留半格事实满 `idle_for`（如 `"30d"`）以吸收迟到的乱序旧消息，防止死灰复燃建档，期满后自动回收存储。

### 2.4 统一寻址、显式边沿转换与静态编译门禁（`[NERV001]`–`[NERV007]`）

- **寻址路径 100% 统一**：在任何位置引用 `gate` 字段，路径恒为 `gate.<name>.<field>`（类型恒为 `State<T>`），严禁在路径中穿插 `.on_true.` 等伪属性。当触发源已携带相同主键 `self.key` 时，`gate.<name>.<field>` 等价于 `gate.<name>[self.key].<field>`；跨主键查询支持显式索引 `gate.<name>[expr].<field>`。
- **字段名区分边沿与电平，内置函数显式提取边沿**：
  - 接收瞬时事件（`Event`）的触发槽统一命名为 **`on`**；需要从 `State<T>` 提取状态跳变瞬间时，显式调用内置函数 **`rising(state_bool)`**（上升沿 `false/null -> true`）、**`falling(state_bool)`**（下降沿 `true -> false`）或 **`changed(state_val)`**（值变更边沿）。
  - 接收持续状态（`State<bool>`）的槽位统一使用 **`while`**（持续计时条件）、**`when`**（同步过滤谓词）或 **`condition`**（`require` 重验条件）。

编译器在 `nerv validate` / `nerv plan` 阶段强制执行七项静态检查：

| 规则编号 | 静态门禁检查内容 | 拦截的典型故障 |
| :--- | :--- | :--- |
| **`[NERV001]`** | 禁止在 `provider` 或 `judge` 中使用浮动模型别名（如 `*-latest`） | 模型静默升级导致概率阈值漂移与 `.nervplan` 不可复现 |
| **`[NERV002]`** | `Event<T>` / `State<T>` / `Result<T>` 静态隔离；禁止跨两个 `signal` 直接运算；禁止将 `State` 未经 `rising/falling/changed` 直接赋给 `on` | 瞬时事件永远无法同时在场导致的空值死规则、电平误当脉冲重复触发 |
| **`[NERV003]`** | `Answer` 概率胶囊禁止直接当 `bool`/`string` 使用，强制经 `prob_above`、`band_noul` 或 `match_answer` 显式拆包并处理 `"uncertain"` | 低置信度猜测伪装成确定性分支盲目外发动作 |
| **`[NERV004]`** | Speed 0 纯洁性检查：禁止在 `gate`（`merge`/`derived`）或 `locals` 中调用 `time.Now()`、随机数或外部网络函数 | 破坏 `ReplayHarness` 确定性回放与 TLA+ 状态归约一致性 |
| **`[NERV005]`** | `task` 单跳只读约束：硬超时 `<= 120s`，禁止绑定含写副作用的插件类型 | `nerv` 退化为失控的长事务工作流引擎 |
| **`[NERV006]`** | 密钥零明文门禁：对齐 `nib/model.SecretRef` 校验规则，禁止硬编码明文 Token/密钥 | 凭证随 `.nervplan`、Actor 快照或日志泄漏 |
| **`[NERV007]`** | `gate.merge` 半格收敛门禁：每个槽位必须由受控半格合并函数或 `latest_by_revision` 构造，禁止受顺序影响的裸覆写 | 邮件或 Webhook 乱序到达导致状态回退或丢证据 |

### 2.5 观察生命周期、盲区巡检与跨速度层三级 `require` 重验

- **观察规则三态生命周期（`Active` / `Dormant` / `Resolved`）**：当某个目标暂缓进入 `Dormant`（休眠态）时，`nerv` 自动释放付费主动轮询配额并冻结关联的 `timeout` 计时器，仅保留零成本被动唤醒锚点；待 `erya` 推送上下文关联变更信号（`erya_context_linked`）或外部被动事件命中时再恢复 `Active`。
  - **一次性神经与声明式退役出口（`nerv { retire "<reason>" { on, when } }`）**：无需新增顶层原语，允许在独立神经单元头部的 `nerv` 块中声明一个或多个 `retire` 出口（遵循 `[NERV002]` 的 `on + when` 事件过滤语法）：
    1. **防提前自杀**：当目标为“动作提交成功后销毁”时，`retire` 绑定 `reflex.<type>.<name>.succeeded` 确认回执事件，确保网络抖动期间 `ReflexActor` 仍能完成重试与对账，绝不在请求尚未确认前自毁；
    2. **防前提破灭僵尸泄漏**：支持并列声明失败作废出口（如前序 `sofa` 任务 `FAILED / CANCELED` 时同样触发 `retire "upstream_aborted"`），将退役原因记入审计日志；
    3. **动态托管与静态 Git 文件分治清理**：通过 `nerv watch add`（或 `.nerv/watches/` 托管目录）投递的临时一次性神经，进入 `Resolved` 后自动扣减虚拟感官引用计数（归零即停轮询）并将配置文件移入 `.nerv/archive/` 归档卸载；写在静态 Git 目录中的规则则仅在状态库落 `Retired` 幂等墓碑并退订采集，绝不擅自修改用户 Git 工作区源码。
- **低配额盲区蓄水池采样（Blind-Spot Reservoir Sampling）**：对未命中任何现有 `neuron` 或 `gate` 的野生信号，按严格受控的低配额做蓄水池均匀抽样落入盲区缓冲池，供 `Cortex` 定期巡检“当前规则体系漏看了哪类新现象”。
- **跨速度层因果六元组与三级 `require` 提交门禁**：所有离开 Speed 0 前往 Speed 1/2 的异步请求统一携带 `{ ResourceKey, EventID, OperationID, PlanRevision, SnapshotRevision, AuthzEpoch }`，返回提交 `reflex` 前执行三级校验：
  1. **授权与存活检查**：规则未撤回、`AuthzEpoch` 仍有效。若已撤权，**严禁发起任何新外部动作，但对已在途的外部操作回执必须 100% 接收、持久化与对账**，防止系统失忆；
  2. **当前业务前提（`condition`）**：在最新 `State<T>` 上重新求值（如订单仍处于 `awaiting_waybill`、新闻未被 `erya` 标记辟谣）；
  3. **关键依赖未篡改（`unchanged`）**：仅比对决策所依赖的具体字段摘要（如 `[gate.issue.title, gate.issue.body]` 或 `[gate.pr.head_sha]`），避免热门实体因无关点赞或评论陷入无限重试活锁。

### 2.6 Stage 1 事件信封、三时间语义与血缘折叠契约

在保留原有跨速因果六元组 `{ ResourceKey, EventID, OperationID, PlanRevision, SnapshotRevision, AuthzEpoch }` 结构不变的前提下，明确事件数据包的基础字段职责：

- **一、三类身份严格分离**：
  1. **`EventID`（消息幂等键）**：回答“这条具体事件/派生消息是否已处理过？”；
  2. **`RootEventIDs []string`（多根因果血缘集合）**：回答“是哪些原始外部事件共同导致了当前结果？”，专用于审计追溯与因果解释，不对多根交集做隐式启发式算分；
  3. **`EvidenceKey`（显式业务证据折叠键）**：回答“这份业务证据在 `neuron` 窗口内是否已计过分？”——单根派生链缺省回退至该单根 ID；多媒转载或跨源同源线索由采集插件或 `erya` 赋予统一聚类键，多根汇合结果须显式声明归并键。
- **二、三类时间戳职责隔离**：
  1. **`OccurredAt`（可选，业务发生时间）**：源端记录或权威系统签发的业务发生时间（如邮件发送时间、仓库签收单签发时间），须结合信源可信度使用；跨通道判断业务先后顺序时，**优先依据权威业务批次/状态版本与可信 `OccurredAt`，严禁误用受采集器故障延迟污染的 `ObservedAt` 比较业务先后**；
  2. **`ObservedAt`（必填，首次观测时间）**：The Machine 采集器首次观测到该事实的时间，用于度量感知延迟及无源端时间信号的兜底时间；
  3. **`IngestedAt`（仅审计，落盘时间）**：`nerv` Ingress 持久化落盘时间，静态禁止参与任何 Speed 0 业务计算。

## 3. `nib` ↔ `nerv` 源码级精确协同协议（基于 `sofa main@8750dfc`）

核对 [lonegunmanb/sofa](https://github.com/lonegunmanb/sofa) `main@8750dfc` 的 `nib/model/task.go`、`nib/model/taints.go`、`nib/server/ws.go`、`nib/server/decisions.go` 与 `nib/worker/executor/` 实际代码，确定以下六项协同契约：

### 3.0 运行时三大 SPI 解耦层：核心零 nib 依赖先行策略

鉴于 `nib` 独立调度器当前仍处于高频演进期，`nerv` 核心仓库在编译依赖（`go.mod`）与运行时架构上与 `nib` 实行**严格的 SPI 接口解耦**——所有超过 10 秒的重型编码、沙箱构建与测试工作原本就由 `sofa` 内部自行调度，而 `nerv` 自身连接 GitHub 与 `sofa` 所需的轮询采集、状态门控及 REST API 触发均为毫秒至秒级轻量 HTTP I/O，**前期完全不需要依赖 `nib` 即可跑通生产级无人值守软件工厂**。`nerv` 内核仅依赖以下三个极薄 SPI 接口：

- **`CollectorHost`（采集宿主接口）**：
  - 前期默认实现 `LocalCollectorHost`：在本地受控协程或轻量插件子进程中运行纯 HTTP/API 增量轮询器（如 GitHub Issues/PRs GraphQL 轮询、`sofa` `GET /api/v1/runs` 状态同步），采集批次直接写入进程内 Ingress 并在落盘后更新本地 SQLite 游标；
  - 后期扩展 `NibCollectorHost`：待 `nib` 稳定后，无缝切换为将重型三方 SDK/浏览器常驻采集器托管至 `nib` 容器。
- **`ActionRunner`（动作与短任务执行接口）**：
  - 前期默认实现 `LocalActionRunner`：直接驱动 `nerv-provider-*` 插件执行单次硬超时 `<= 10s` 的纯网络 API 型 `reflex`（如调用 `sofa` `POST /api/v1/runs`、GitHub 回帖、带 `sha` CAS 的 PR 合并），**完整保留 `ReflexActor` 的 SQLite 本地原子 Outbox、确定性 `OperationID`、三级 `require` 重验与 `Unknown -> Reconciling` 对账状态机**，但禁止执行任意本地宿主机 Shell/容器命令；
  - 后期扩展 `NibActionRunner`：待 `nib` 稳定后挂载，解锁 `<= 120s` 沙箱只读 `task`、`reflex "nib_run_task"` 自定义容器逃生舱以及带硬件隔离的本地 ML/FPGA 推理 Worker。
- **`BlobStore`（大载荷 Claim-Check 存储接口）**：
  - 前期默认实现 `LocalCASBlobStore`（本地内容寻址目录 `.nerv/blobs/sha256/` 或轻量 `versitygw` S3），零 `nib/blob` 代码耦合；后期可按配置切换至共享 `nib/blob`。

### 3.1 常驻采集器运行模型与绕过 `WSHub` 的直投信号通道

- **`nib.TaskActor` 只管容器生命周期，不执行采集代码**：需要沙箱隔离或三方 SDK 环境的长生命周期采集器作为常驻 `TaskSpec` 提交给 `nib`。`TaskActor` 与 `sofa` 现有用法一致，仅负责 Worker 容器租约、心跳续期、节点失联后的 `Attempt++` 换机拉起以及游标检查点 `rt.Checkpoints().Save(...)` 托管。
- **严禁通过 `nib` `WSHub` 传输业务 `signal`**：源码 `nib/server/ws.go:19` 的 `WSHub`（`defaultWSClientBuffer = 512`）是面向状态通知的内存有损广播通道，慢消费者满帧即丢弃。常驻采集器必须持任务作用域鉴权 Token，通过 HTTP/gRPC **直接向 `nerv` 的幂等 Ingress 接口 `POST` 信号批次**，仅在收到 `nerv` `200 OK` 持久化确认后，才调用 `rt.Checkpoints().Save` 推进采集游标，实现至少一次投递 + `nerv` 端幂等去重的零丢包闭环。

### 3.2 防饥饿敏捷节点污点隔离（`dedicated:nerv`）

为防止 `sofa` 大规模编译测试或 `r42` 批量深研占满整个 `nib` Worker 池导致 `nerv` 秒级感知与紧急响应饥饿：

- 为 `nerv` 划分专用敏捷 Worker 机器并配置节点污点 `taints = ["dedicated:nerv"]`；
- `nerv` 提交的常驻采集器、`task` 与紧急 `reflex` 自动携带 `tolerations = ["dedicated:nerv"]`；
- 依据 `nib/model/taints.go:55` 的 `ToleratesAll` 双向匹配语义：未携带该容忍的 `sofa` / `r42` 任务无法调度到 `nerv` 专机，而当 `nerv` 专机满载时，`nerv` 任务仍可平滑溢出至无污点的公共 Worker 节点。

### 3.3 `nerv-provider-nib` 官方双工插件（集群自省信号源 + 通用任务逃生舱）

`nib` 既是 `nerv` 的下层算力底座，也是 `nerv-provider-nib` 插件纳管的外部系统：

- **上行自省信号源（`signal "nib_task_event"` / `"nib_worker_event"`）**：消费 `nib` 的 `WatchEvents` 增量流并结合 `ListWorkers` / `ListDecisions` 周期对账（例如监控任务进入 `WAITING_HUMAN` 超 30 分钟发提醒、GPU 节点掉线告警、队列积压预警）。**安全红线**：（1）由 `nib` 故障信号触发的诊断任务必须打上递归深度免疫标记，严禁诊断任务失败再次触发同一规则形成风暴；（2）`nerv` 进程内置独立于 `nib` 的本地轻量紧急告警通道，确保 `nib` 全集群不可用时仍能向外发出最高优求救信号。
- **下行通用任务逃生舱（`reflex "nib_run_task"`）**：1:1 映射 `nib/model/task.go:263-273` 的 `TaskSpec`（开放 `executor`、`priority`、`resources`、`inputs`、`secret_refs`、`payload`），让用户无需先开发专用业务插件即可直接在 `nib` 上运行自定义容器或脚本。因内核无法静态获知自定义脚本是否幂等，**`nib_run_task` 默认强制使用 `recovery_policy = "manual"`**，仅在用户确认脚本幂等时允许显式覆盖为 `"automatic"`。

### 3.4 `ReflexActor` 本地原子 Outbox、`RecoveryPolicy` 扩展与确定性 `TaskID`

1. **同 Actor 原子 Outbox 交接**：当 `rising(gate.x.pin)`、`neuron.fired` 或 `timeout.expired` 触发时，源状态 Actor 在自身单次 Turn 的 `SaveState` 事务内原子写入状态变更与待派发 Outbox 记录（写前预挂持久 Reminder），再投递给 `ReflexActor(operationID)`，不引入跨 Actor 分布式事务。
2. **区分两类 `Unknown`**：严格区分 `nib` 超 7 天回执保留期的历史失忆 `RESULT_UNKNOWN`（Stage 13 Slice 213）与 `ReflexActor` 外部请求发出后 Worker 瞬间失联的即时不确定态 `Unknown -> Reconciling -> Succeeded | Pending | ManualReview`（无关联活跃 Task 的人工裁决对接 `nib/server/decisions.go` Stage 13 Slice 207 持久化实现）。
3. **对 `nib/model.TaskSpec` 的最小通用扩展**：新增 `RecoveryPolicy`（`"automatic"` 默认失联自动换机续跑；`"manual"` 失联释放租约但禁止自动重放，交由 `ReflexActor` 对账或人工裁决）。
4. **确定性 `TaskID` 与三档副作用分级**：构造 `OwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: operationID, SubID: reflexAddr}` 生成确定性 SHA-256 `TaskID`。插件按操作性质内置声明：
   - `idempotent`（`RecoveryAutomatic`）：如 `sofa_new_run`（复用 `internal/server/handlers.go:553` 指定 `run_id`）、`r42_new_research`、`erya_record_observation`；
   - `reconcilable`（`RecoveryAutomatic` + 先查后补）：如 GitHub 评论、发信、PR 合并。单纯“执行前重读（Read-Before-Act）”仍存在重读与写入之间的毫秒级竞态窗口（如重读 PR `v1` 全绿后、调用合并 API 前的 1 秒内有人推送了未检查的 `v2`）。因此高危外部写操作插件必须遵循四步闭环：（1）执行前重验远端权威状态；（2）**提交写请求时携带预期版本或原子条件参数**（如 [GitHub Merge PR API](https://docs.github.com/en/rest/pulls/pulls) 的 `sha`、HTTP `If-Match` ETag、数据库乐观锁版本号）；（3）遇远端 `409 Conflict` / `412 Precondition Failed` 拒绝时安全中止本次执行并交回 `gate` 按新版本重评；（4）若远端目标系统不支持原子条件写入，插件必须在元数据中降级声明并限制无人值守高危自动放行；
   - `non_replayable`（`RecoveryManual`）：无幂等键且不可对账的外部操作及默认配置的 `nib_run_task`。
5. **双标记防自激回环**：严格分离资源来源标记（Origin Marker）与单次操作标记（Operation Marker），`self_origin` 过滤必须联合校验可信发送方身份（认证 Bot/App ID）与已登记 `OperationID`，绝不单凭易被伪造的正文隐藏注释。

## 4. nerv v2.2 核心原语速查表（`4 + 3` 体系）

| 类别 | 原语语法形态 | 生命周期类型 | 核心回答的问题与关键契约 |
| :--- | :--- | :--- | :--- |
| **外部插件** | `signal "<provider>_<type>" "<name>"` | `Event<T>` | **我看到了什么？** 物理采集通道合并、三类投递承诺、双标记防回声、`> 4 KiB` 自动卸载 `nib/blob` |
| **外部插件** | `judge "<provider>_<type>" "<name>"` | `Result<T>` | **我如何快速理解它？** 锁定模型快照版本，支持并行独立 `Noul`，产出 `Answer` 胶囊强制显式拆包 |
| **外部插件** | `task "<provider>_<type>" "<name>"` | `Result<T>` | **行动前还需补齐什么只读上下文？** `nib` 单跳只读短任务（`<= 120s`），零外部写副作用 |
| **外部插件** | `reflex "<provider>_<type>" "<name>"` | `Event<T>`（回执） | **当前有效授权下执行什么原子动作？** 插件强类型 Schema + 内置幂等档位 + 三级 `require` 提交前重验 |
| **内核运算** | `neuron "<name>"` | `State<T>` | **近期弱迹象是否积累到值得关注？** `key_by` 叙事分片、漏水衰减、分母保护统计输入、冷却行动不静音感知 |
| **内核运算** | `gate "<name>"` | `State<T>` | **事实拼图与门控条件是否齐备？** `on` → `merge`（连接半格免疫乱序）→ `derived`（多输出引脚）→ `gc` |
| **内核运算** | `timeout "<name>"` | `State<T>` + `.expired` | **某状态是否持续过久仍未解除？** `while` 持续为真满 `after` 报警，中途变假当场撤防清零，可选 `repeat_every` |

## 5. 五大实战场景 `.nerv.hcl` 伪代码（v2.2 统一语法版）

公共头部声明（插件源版本锁定、模型精确快照版本锁定与无公网轮询配置）：

```hcl
nerv {
  required_providers {
    github   = { source = "github.com/lonegunmanb/nerv-provider-github", version = "~> 0.1.0" }
    jin10    = { source = "github.com/lonegunmanb/nerv-provider-jin10", version = "~> 0.1.0" }
    typesafe = { source = "github.com/lonegunmanb/nerv-provider-typesafe", version = "~> 0.1.0" }
    sofa     = { source = "github.com/lonegunmanb/nerv-provider-sofa", version = "~> 0.1.0" }
    r42      = { source = "github.com/lonegunmanb/nerv-provider-r42", version = "~> 0.1.0" }
    erya     = { source = "github.com/lonegunmanb/nerv-provider-erya", version = "~> 0.1.0" }
    nib      = { source = "github.com/lonegunmanb/nerv-provider-nib", version = "~> 0.1.0" }
    mail     = { source = "github.com/lonegunmanb/nerv-provider-mail", version = "~> 0.1.0" }
  }
}

provider "github" {
  token_ref = secret.github_pat.ref
  transport = "poll" # 插件内部分路管理 Issues 增量游标与 PR/Checks GraphQL 聚合轮询 + 周期对账
}

provider "typesafe" {
  api_key_ref = secret.typesafe_key.ref
  model       = "jev-2026-11-03" # [NERV001] 锁定精确快照版本，禁用浮动 *-latest
}
```

### 5.1 场景一：GitHub 新 Issue 自动分诊 → 低置信度安全刹车 / 高置信度加载 Skill 回复

```hcl
signal "github_issue_event" "incoming" {
  repo = "lonegunmanb/sofa"
}

# 维护每条 Issue 的最新开放状态与标题正文快照，供异步回复发布前做未篡改重验
gate "issue_tracker" {
  key_by = number

  on "sync" {
    from = signal.github_issue_event.incoming
    key  = self.event.number
  }

  merge {
    is_open = latest_by_revision(on.sync.updated_at_seq, on.sync.state == "OPEN")
    title   = latest_by_revision(on.sync.updated_at_seq, on.sync.title)
    body    = latest_by_revision(on.sync.updated_at_seq, on.sync.body)
  }

  derived {
    open = is_open == true
  }

  gc {
    when     = is_open == false
    idle_for = "14d"
  }
}

judge "typesafe_choice" "triage_kind" {
  on   = signal.github_issue_event.incoming
  when = self.event.action == "opened"
  text = "${self.event.title}\n\n${self.event.body}"

  options  = ["bug_report", "question", "feature_request", "other"]
  criteria = file("./skills/triage-criteria/SKILL.md")
}

locals {
  triage_route = match_answer(judge.typesafe_choice.triage_kind.answer, { min_prob = 0.70 }, {
    uncertain       = "needs_human"
    bug_report      = "bug_report"
    question        = "question"
    feature_request = "feature_request"
    other           = "other"
  })

  handler_skills = {
    bug_report      = "./skills/handle-bug/SKILL.md"
    question        = "./skills/handle-question/SKILL.md"
    feature_request = "./skills/handle-feature/SKILL.md"
    other           = "./skills/handle-general/SKILL.md"
  }
}

# 低置信度：真正刹住自动回帖，仅打上人工分诊标签
reflex "github_add_labels" "escalate_uncertain" {
  on           = judge.typesafe_choice.triage_kind.completed
  when         = local.triage_route == "needs_human"
  repo         = "lonegunmanb/sofa"
  issue_number = self.event.number
  labels       = ["needs-triage"]
}

# 高置信度：派发 nib 单跳只读短任务，挂载对应 Skill 起草回复
task "github_skill_draft" "draft_reply" {
  on           = judge.typesafe_choice.triage_kind.completed
  when         = local.triage_route != "needs_human"
  skill_file   = local.handler_skills[local.triage_route]
  read_repo    = "lonegunmanb/sofa"
  issue_number = self.event.number
  timeout      = "90s"
}

# 发布前三级 require 重验：路人点赞不阻塞，但若 Issue 已关闭或提问者改了标题/正文则自动作废旧草稿
reflex "github_issue_comment" "post_advice" {
  on           = task.github_skill_draft.draft_reply.succeeded
  repo         = "lonegunmanb/sofa"
  issue_number = self.result.issue_number
  body         = self.result.reply_markdown

  require {
    condition = gate.issue_tracker[self.result.issue_number].open
    unchanged = [
      gate.issue_tracker[self.result.issue_number].title,
      gate.issue_tracker[self.result.issue_number].body,
    ]
  }
}
```

### 5.2 场景二：Maintainer 口令零模型直通 → 提取全楼规格启动 `sofa` Run + 2 小时超时看门狗

**零 `nib` 快启模式注记**：核对 `sofa` `internal/server/handlers.go:551-638` 现成实现，`POST /api/v1/runs` 原生支持上传预编译 `.sofaplan` 归档并通过 `multipart/form-data` 同时传入调用方指定的幂等 `run_id`（遇重放返回 `409 Conflict` `ErrRunConflict`，可配合 `GET /api/v1/runs/{run_id}` 对账）及 `envs` 运行时变量覆盖。因此在未挂载 `nib`（暂不启用 `task "sofa_issue_compiler"`）的前三步 MVP 中，`reflex "sofa_new_run"` 可直接由 `LocalActionRunner` 在 `< 200ms` 内将 `ISSUE_NUMBER`、`REPO_URL` 与确定性 `run_id = "nerv-" + operationID` 提交给 `sofa server`，把读取 Issue 全楼上下文与制定编码方案的重任直接交给 `sofa` 工作流的首个节点执行，实现 100% 零 `nib` 耦合的自动接单。

```hcl
signal "github_issue_comment" "cmd" {
  repo = "lonegunmanb/sofa"
}

signal "sofa_run_event" "run_status" {}

locals {
  # Speed 0 确定性直通：即使外部模型离线，Maintainer 指令依然 100% 可用
  is_maintainer = contains(["OWNER", "MEMBER", "COLLABORATOR"], signal.github_issue_comment.cmd.author_role)
  is_fix_bug    = can(regex("@themachine\\s+修复这个\\s*bug", signal.github_issue_comment.cmd.body))
  is_impl_feat  = can(regex("@themachine\\s+实现这个需求", signal.github_issue_comment.cmd.body))
  authorized    = local.is_maintainer && (local.is_fix_bug || local.is_impl_feat)
}

task "sofa_issue_compiler" "extract_vars" {
  on           = signal.github_issue_comment.cmd
  when         = local.authorized
  repo         = "lonegunmanb/sofa"
  issue_number = self.event.issue_number
  work_mode    = local.is_fix_bug ? "bugfix" : "feature"
  timeout      = "120s"
}

# idempotent 插件动作：插件内置将 OperationID 映射为 sofa run_id，换机重试绝不创建重复 Run
reflex "sofa_new_run" "dispatch_to_sofa" {
  on            = task.sofa_issue_compiler.extract_vars.succeeded
  when          = self.result.ready
  module_source = "git::https://github.com/lonegunmanb/sofa-modules.git//autonomous-dev?ref=v1.4.0"

  # 锁死仓库与工作模式等控制参数，防御 Issue 楼层路人 Prompt Injection
  variables = {
    repo_url        = "https://github.com/lonegunmanb/sofa.git"
    issue_number    = self.result.issue_number
    work_mode       = self.result.work_mode
    specification   = self.result.specification
    repro_or_accept = self.result.repro_or_accept
    focus_packages  = self.result.focus_packages
  }
}

# 跟踪已启动的 sofa Run 是否仍在运行（乱序收到终态事件同样安全收敛）
gate "sofa_run_sla" {
  key_by = string # run_id

  on "started" {
    from = reflex.sofa_new_run.dispatch_to_sofa.succeeded
    key  = self.event.run_id
  }

  on "status" {
    from = signal.sofa_run_event.run_status
    key  = self.event.run_id
  }

  merge {
    started_at   = min_time(on.started.observed_at)
    terminal_at  = max_time(on.status.terminal_at)
    issue_number = max(on.started.issue_number)
  }

  derived {
    in_progress = started_at != null && terminal_at == null
    finished    = terminal_at != null
  }

  gc {
    when     = finished
    idle_for = "7d"
  }
}

timeout "sofa_delivery_overdue" {
  while = gate.sofa_run_sla.in_progress
  after = "2h"
}

reflex "github_issue_comment" "notify_sla_delay" {
  on           = timeout.sofa_delivery_overdue.expired
  repo         = "lonegunmanb/sofa"
  issue_number = gate.sofa_run_sla.issue_number
  body         = "当前自动开发任务（Run `${self.key}`）已持续运行超过 ${self.event.elapsed} 仍未抵达终态，请维护者留意进展。"

  require {
    condition = gate.sofa_run_sla.in_progress
  }
}
```

### 5.3 场景三：PR 检查全绿 + 独立 Agent 审查批准 + 非关键路径标签 → 半格防乱序门控与重读合并

```hcl
signal "github_pr_state" "pr"         { repo = "lonegunmanb/sofa" }
signal "github_checks_rollup" "ci"    { repo = "lonegunmanb/sofa" }
signal "github_pr_review" "agent_rev" { repo = "lonegunmanb/sofa", reviewer = "sofa-independent-reviewer" }

# 每个可替换状态对象拥有独立单调序号，如实反映重跑失败、新 Push 冲掉旧审批与摘除标签
gate "pr_auto_merge" {
  key_by = number # pr_number

  on "pr" {
    from = signal.github_pr_state.pr
    key  = self.event.pr_number
  }

  on "ci" {
    from = signal.github_checks_rollup.ci
    key  = self.event.pr_number
  }

  on "review" {
    from = signal.github_pr_review.agent_rev
    key  = self.event.pr_number
  }

  merge {
    pr_open             = latest_by_revision(on.pr.updated_at_seq, on.pr.state == "OPEN")
    head_sha            = latest_by_revision(on.pr.updated_at_seq, on.pr.head_sha)
    labels              = latest_by_revision(on.pr.updated_at_seq, on.pr.labels)
    checks_sha          = latest_by_revision(on.ci.check_eval_seq, on.ci.head_sha)
    all_required_passed = latest_by_revision(on.ci.check_eval_seq, on.ci.all_required_passed)
    review_sha          = latest_by_revision(on.review.submitted_at_seq, on.review.commit_sha)
    review_status       = latest_by_revision(on.review.submitted_at_seq, on.review.verdict)
  }

  derived {
    ready = (
      pr_open == true &&
      head_sha != null &&
      contains(labels, "非关键路径") &&
      checks_sha == head_sha &&
      all_required_passed == true &&
      review_sha == head_sha &&
      review_status == "APPROVED"
    )
  }

  gc {
    when     = pr_open == false
    idle_for = "7d"
  }
}

# rising() 提取从 false -> true 的上升沿；插件在发起合并前重读远端权威状态并核验 expected_head_sha
reflex "github_merge_pr" "merge_non_critical" {
  on = rising(gate.pr_auto_merge.ready)

  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.head_sha]
  }

  repo              = "lonegunmanb/sofa"
  pr_number         = self.key
  expected_head_sha = gate.pr_auto_merge.head_sha
  verify_labels     = ["非关键路径"]
  merge_method      = "squash"
}
```

### 5.4 场景四：金十 EUV 光反射镜快讯 → 持续更新 `erya` 世界模型 + 按事件分片冷却唤醒 `r42` 深研

```hcl
signal "jin10_flash" "wire" {
  every = "30s"
  filter = {
    keywords       = ["EUV", "光刻机", "光反射镜", "多层膜反射镜", "极紫外", "超精密光学"]
    semantic_query = "半导体极紫外光刻机核心光学反射镜、光源或超精密部件国产研发制造突破"
    min_similarity = 0.78
  }
}

# 并行独立 Noul 问题：不强行互斥，准确识别技术关联度、实质突破性与官方辟谣
judge "typesafe_noul" "euv_wire_eval" {
  on   = signal.jin10_flash.wire
  text = self.event.content

  questions = {
    relates_to_euv_core = "报道中的高精度光反射镜或光学部件是否可应用于 EUV 光刻机光路或光源核心子系统？"
    is_substantive_news = "报道是否陈述了具体的制造成功、技术指标突破或交付进展，而非无实质进展的问答或旧闻？"
    is_retraction       = "该消息是否为针对此前技术突破报道的澄清、否认或官方辟谣？"
  }
}

# 1. 感知永不静音：无论新突破还是后续官方辟谣，一律持续写入 erya 世界模型
reflex "erya_record_observation" "record_euv_evidence" {
  on = judge.typesafe_noul.euv_wire_eval.completed
  when = (
    prob_above(self.result.relates_to_euv_core, 0.75) ||
    prob_above(self.result.is_retraction, 0.75)
  )

  topic        = "china_euv_supply_chain"
  story_key    = self.event.story_cluster_id
  is_retracted = prob_above(self.result.is_retraction, 0.80)
  artifact_ref = self.event.artifact_ref
}

# 2. 行动按具体叙事主题（story_cluster_id）施加 24h 冷却：防几十家媒体转载重复启动 r42，但不吞掉同日其他新突破
neuron "euv_story_research" {
  key_by    = string
  threshold = 1.0
  decay     = "2h"
  cooldown  = { mute_for = "24h" }

  input "substantive_breakthrough" {
    from = judge.typesafe_noul.euv_wire_eval.completed
    key  = self.event.story_cluster_id
    score = (
      prob_above(self.result.relates_to_euv_core, 0.80) &&
      prob_above(self.result.is_substantive_news, 0.75) &&
      !prob_above(self.result.is_retraction, 0.50)
    ) ? 1.0 : 0.0
  }

  emit "launch_study" {
    headline     = self.event.content
    artifact_ref = self.event.artifact_ref
  }
}

reflex "r42_new_research" "euv_gap_and_market_study" {
  on            = neuron.euv_story_research.fired["launch_study"]
  workflow_plan = "s3://machine-plans/r42/tech-chokepoint-and-market-impact.r42plan"

  require {
    condition = !erya.story[self.key].retracted
  }

  inputs = {
    seed_news_text     = self.event.headline
    seed_news_artifact = self.event.artifact_ref
    research_questions = [
      "核实本次高精度光反射镜技术指标与蔡司量产多层膜反射镜的真实差距，拆解距离 EUV 整机系统还有多远？",
      "评估该进展对超精密光学、镀膜材料与设备产业链标的的潜在影响，区分短期情绪催化与中长期业绩兑现条件。"
    ]
  }
}
```

### 5.5 场景五：供应链异常订单乱序状态收敛 + 周期催单 + `nib_run_task` 通用容器逃生舱

```hcl
signal "mail_message" "supplier_inbox"          { folder = "INBOX" }
signal "logistics_carrier_event" "waybill_feed" { region = "APAC" }
signal "erp_goods_receipt" "warehouse_grn"      { warehouse_group = "CN-EAST" }

# 同一封邮件即使同时提及“此前延期”与“今早重发”，两项独立 Noul 概率也可同时触发
judge "typesafe_noul" "mail_intent" {
  on   = signal.mail_message.supplier_inbox
  text = self.event.body

  questions = {
    mentions_delay   = "Does the sender report a production or delivery delay for this order?"
    claims_reshipped = "Does the sender claim a replacement or reshipment has been sent?"
  }
}

gate "supplier_order" {
  key_by = string # order_id

  on "delay_mail" {
    from = judge.typesafe_noul.mail_intent.completed
    when = prob_above(self.result.mentions_delay, 0.80)
    key  = self.event.extracted_order_id
  }

  on "reship_mail" {
    from = judge.typesafe_noul.mail_intent.completed
    when = prob_above(self.result.claims_reshipped, 0.80)
    key  = self.event.extracted_order_id
  }

  on "carrier_track" {
    from = signal.logistics_carrier_event.waybill_feed
    key  = self.event.order_id
  }

  on "warehouse_grn" {
    from = signal.erp_goods_receipt.warehouse_grn
    key  = self.event.order_id
  }

  # 半格事实归并：跨异构通道比较业务先后采用可信源端 occurred_at（或发货批次号 shipment_seq），避免采集器延迟污染业务时序
  merge {
    delay_at       = max_time(on.delay_mail.occurred_at)
    reship_at      = max_time(on.reship_mail.occurred_at)
    waybill_at     = max_time(on.carrier_track.occurred_at)
    receipt_at     = max_time(on.warehouse_grn.occurred_at)
    carrier_status = latest_by_revision(on.carrier_track.status_seq, on.carrier_track.status)

    evidence_refs  = set_union(
      on.delay_mail.artifact_ref,
      on.reship_mail.artifact_ref,
      on.carrier_track.artifact_ref,
      on.warehouse_grn.artifact_ref,
    )
  }

  derived {
    latest_incident_at = max_time(delay_at, reship_at)
    is_open            = latest_incident_at != null && (receipt_at == null || receipt_at < latest_incident_at)
    has_reship_waybill = reship_at != null && waybill_at != null && waybill_at >= reship_at

    # 三根清晰的输出引脚：一旦收到新运单或仓库直接签收，awaiting_waybill 立即跌回 false 自动取消 timeout
    awaiting_waybill   = is_open && reship_at != null && !has_reship_waybill
    transit_blocked    = is_open && carrier_status == "exception"
    resolved           = latest_incident_at != null && receipt_at != null && receipt_at >= latest_incident_at
  }

  gc {
    when     = resolved
    idle_for = "30d"
  }
}

timeout "missing_waybill" {
  while        = gate.supplier_order.awaiting_waybill
  after        = "24h"
  repeat_every = "12h"
}

reflex "mail_send_alert" "chase_missing_waybill" {
  on = timeout.missing_waybill.expired

  require {
    condition = gate.supplier_order.awaiting_waybill
    unchanged = [gate.supplier_order.waybill_at, gate.supplier_order.receipt_at]
  }

  to          = ["buyer-oncall@corp.internal"]
  subject     = "【超时核查】订单 ${self.key} 承诺重发已逾 ${self.event.elapsed} 仍无承运单"
  attachments = gate.supplier_order.evidence_refs
}

# 通用逃生舱示例：无需编写专门清关插件，直接通过 nerv-provider-nib 在 nib 上拉起自定义容器打包报关证据
reflex "nib_run_task" "generate_customs_bundle" {
  on = rising(gate.supplier_order.transit_blocked)

  require {
    condition = gate.supplier_order.transit_blocked
    unchanged = [gate.supplier_order.carrier_status]
  }

  executor        = "sandbox.container"
  recovery_policy = "manual" # 自定义脚本默认保守禁止失联盲目重跑
  priority        = 50

  resources = {
    milli_cpu    = 1000
    memory_bytes = 536870912
    tolerations  = ["dedicated:nerv"]
  }

  inputs = gate.supplier_order.evidence_refs
  secret_refs = [
    { name = "customs_token", source = "CUSTOMS_API_KEY", scope = "redact_only" }
  ]

  payload = jsonencode({
    image   = "registry.corp.internal/ops/customs-packager:v1.4"
    command = ["pack-dossier", "--order", self.key]
  })
}
```

### 5.6 场景六：一次性串联神经（指定 sofa 任务完成后自动触发下一棒并自毁卸载）

```hcl
# 通过 `nerv watch add chain-slice-208.nerv.hcl` 动态投递的一次性托管神经
nerv {
  # 1. 功成身退：确认下一棒 sofa Run 真正创建成功（201 Created 或对账确认）后自动卸载并归档本文件
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }

  # 2. 前提破灭作废：若前序 run-207 以失败/取消/删除终结，自动作废卸载，防止永久空转轮询
  retire "upstream_aborted" {
    on   = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}

signal "sofa_run_event" "watch_207" {
  run_id = "run-207"
}

reflex "sofa_new_run" "start_slice_208" {
  on        = signal.sofa_run_event.watch_207
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"

  envs = {
    UPSTREAM_RUN_ID = self.event.run_id
  }
}
```

## 6. 形式化验证矩阵、六阶段路线与立项工程蓝图

### 6.1 采用 `specgen` 同源双生成 Go + TLA+ 的核心 Actor 状态机

| 核心 Actor 状态机 | 必验安全性与活性性质（TLC 模型检验） |
| :--- | :--- |
| **`GateActor`**（原 `LatchActor`） | `merge` 半格在任意乱序/重复投递下最终状态唯一收敛；`latest_by_revision` 同版本异参必进 `conflict`；`rising/falling/changed` 边沿与本地动作 Outbox 同事务原子落盘；未满足 `gc.when` 的实例零驱逐 |
| **`TimeoutActor`**（原 `ExpectationActor`） | `while` 状态震荡（`true -> false -> true`）、定时器到期 Tick 与规则撤权（Revoke）并发交错时零过期幽灵报警，`repeat_every` 仅在持续保持 `true` 周期内触发 |
| **`ReflexActor`** | 按 `OperationID` 幂等接收；撤权后零新外部动作发起但 100% 吸收在途回执；`non_replayable`（及默认 `nib_run_task`）Worker 失联必停于 `Unknown` 不盲目重放 |
| **`NeuronActor`** | 惰性指数衰减在乱序逻辑时钟下的单调安全边界；`cooldown` 期间仅抑制指定 `emit` 动作、不丢弃并发到达的新证据血缘 |

### 6.2 “零 `nib` 先行、三步点亮黑灯工厂、七步递进演进”实施路线图

前六个步骤 **100% 零 `nib` 依赖**：前三步零大模型点亮无人值守软件工厂，第四步补齐单二进制内嵌 WebUI 观测驾驶舱，第五、六步接入纯网络 API `judge` 与 `neuron`/`erya`/`r42`，最后在第七步待 `nib` 完全稳定后挂载分布式沙箱执行适配器：

| 步骤 | 核心交付范围 | 最快验证方式与里程碑产出 |
| :--- | :--- | :--- |
| **Step 1：离线确定性内核与 `ReplayHarness`（零网络、零 `nib`）** | `EventEnvelope`、SQLite 状态与 Outbox 存储、`LocalCASBlobStore`、基于 `golden` 的核心编译器（`signal`/`gate`/`timeout`/`reflex` + `nerv { retire }` 单元退役生命周期 + `rising/falling/changed` + `[NERV001]`–`[NERV007]`）、`GateActor` + `TimeoutActor` + `ReflexActor`（配 `FakeActionRunner`）及 `specgen` TLA+ 规约 | **第 1 阶段即可写 `.nerv.hcl` 跑测试**：执行 `nerv replay` 喂入模拟 Issue 与 PR 24 种乱序 JSONL 事件流，10ms 内在本地单测中断言状态收敛、超时报警与动作触发序列 |
| **Step 2：单向接单闭环 `GitHub → nerv → sofa`（半自动工厂）** | `LocalCollectorHost`、`LocalActionRunner`（纯网络 API 保护）、`.nerv/watches/` 动态一次性神经托管与自动归档、`nerv-provider-github`（评论增量轮询 + 回帖 + Bot 双标记防回声）、`nerv-provider-sofa`（对接 `POST /api/v1/runs` 幂等 `run_id` + `envs` 注入，及 `GET /api/v1/runs/{run_id}` 状态轮询） | **首次真机连上 `sofa`**：在真实 GitHub Issue 评论 `@themachine 修复这个 bug`（或打标），`nerv --dev` 自动拉起唯一 `sofa` Run、回帖登记，并在超过 2h 未完成时自动回帖告警；杀进程重启零重发 |
| **Step 3：双向全闭环 `sofa PR → CI & Review → CAS 自动合并`（无人值守工厂 1.0）** | `nerv-provider-github` 补齐 PR 状态、Checks 汇总与独立 Reviewer 结论聚合轮询，以及携带 `expected_head_sha` 原子条件提交（`409 Conflict` 自动退回重评）的 `reflex "github_merge_pr"` | **点亮完整无人值守软件工厂**：从 Issue 指令 → `sofa` 自动编码提 PR → `nerv` `gate` 盯住 CI 全绿 + 独立审查 `APPROVED` + `非关键路径` 标签 → 自动 Squash Merge 全程无人干预 |
| **Step 4：内嵌 WebUI 观测驾驶舱、目录治理与 `module` 静态展开（仍零 `nib`）** | 类 `erya` 目录权限治理（`public`/`internal`/`private` + `VaultFence` + 镜像磁盘目录树）、`reflex` 激发后绝对不应期 `cooldown`、Terraform 风格 `module` 块编译期静态展开与纯 Go `nerv init` 远程锁文件、受控 REST + 权限裁剪 WebSocket 观测/人工裁决 API + 经 Google Stitch 设计定稿后内嵌至 `internal/webui`（`go:embed`）的 Vue 3 驾驶舱 | **`nerv server --dev --listen` 开箱即看全局**：浏览器打开即一目了然看到当前活跃/退役神经总数、有多少 `gate`/`timeout`/`reflex`/`COOLDOWN` 正运行到一半、多文件/子模块只读 HCL 源码与实时事件流，仍保持单二进制零外部依赖启动 |
| **Step 5：接入 Speed 1 HTTP/gRPC API 型 `judge` 概率分诊、影子评测与 `cutover` 热更新（仍零 `nib`）** | Speed 1 锁外异步评估池、`nerv-provider-typesafe`（纯网络 API 并行 `Noul`、`Choice`、`Score`）、三族 `Answer` 胶囊与五态结果信封、`Constitution` 数据出境门禁、`shadow` 影子双跑框架（并在 WebUI 挂载影子对账面板），以及同 `unitID` **`cutover` 热更新**（递增 `AuthzEpoch` 安全作废旧未决 `gate`/`timeout`、100% 保留在途 `reflex` 回执吸收与 `cooldown` 冷却期、下一轮 `signal` 自动对齐现实） | 跑通野生 GitHub 新 Issue 自动语义分诊、低置信度安全刹车打标、高置信度直接 API 分流/路由与生产规则零失忆 `cutover` 热升级（沙箱只读 `task` 延后至 Step 7 挂载 `nib` 解锁） |
| **Step 6：接入 `neuron` 弱信号积分、`erya`/`r42` 联动与丘脑路由（仍零 `nib`）** | **`NeuronActor`**（正负双通道半格 + `EvidenceKey` 最小时间锚点指数折现）、观察目标 `Active/Dormant/Resolved` 生命周期、盲区蓄水池采样，以及多目标虚拟感官合并与亚毫秒混合路由（并在 WebUI 挂载脉冲电位与盲区巡检视图） | 跑通 7×24 突发新闻驱动 `erya` 持续更图（含辟谣吸收）与防刷屏唤醒 `r42` 深研，完成万级休眠规则混部压测 |
| **Step 7：挂载 `nib` 分布式执行适配器（最晚接入，待 `nib` 完全稳定）** | 独立模块实现 `NibCollectorHost`、`NibActionRunner`、`nerv-provider-nib`（集群自省信号 + `nib_run_task` 容器逃生舱 + 原生一等只读代码评估 `task` **`nib_go_eval`** 与 **`nib_rust_eval`**，100% 卸载至 `nib` 沙箱并按 `(code_sha256, toolchain_version)` 缓存编译产物，保持 `nerv` 零本地编译器与零 CGo）、`dedicated:nerv` 污点调度与 `nib` `RecoveryPolicy` 扩展，同时解锁 `<= 120s` 沙箱只读 `task` 与本地 GPU/ONNX 推理型 `judge` | 内核零改动切换至分布式 `nib` Worker 池，通过 Worker 断网/杀容器故障注入下的幂等恢复、人工裁决、Go/Rust 自定义只读逻辑沙箱评估与高置信度加载 Skill 回复验收 |

### 6.3 `nerv` 立项仓库初始化目录与质量门禁规范

对标 `sofa` 与 `r42` 的黑灯工厂工程纪律（TDD 先行、`.golangci.yml` 强制 `funlen <= 80` 与 `gocognit <= 30`、纯领域状态机与 I/O 彻底隔离、本地测试采用 `versitygw` S3 后端且保留 `nerv --dev` 单二进制零外部依赖启动红线），建议 `github.com/lonegunmanb/nerv` 初始模块划分如下：

- `cmd/nerv/`：CLI 与守护进程入口（`nerv validate`、`nerv plan`、`nerv replay`、`nerv watch add/list`、`nerv server --dev`）。
- `internal/spi/`：`CollectorHost`、`ActionRunner`、`BlobStore` 三大运行时解耦接口（纯标准库类型，零 `nib` import）。
- `internal/runtime/local/`：Step 1–3 默认本地运行时（SQLite 状态/游标/Outbox 存储、`LocalCASBlobStore`、`LocalCollectorHost` 与 `<= 10s` 纯 HTTP `LocalActionRunner`）。
- `internal/lang/`：基于 `golden` 的 `4 + 3` 块解析器、`Event/State/Result` 类型检查器、`rising/falling/changed` `OverrideFunctions` 与 `[NERV001]`–`[NERV007]` 静态诊断器。
- `internal/actor/{gate,timeout,reflex,neuron}/`：`specgen` 同源双生成的纯确定性状态归约层（零 `time.Now()`、零网络 I/O）。
- `internal/replay/`：`ReplayHarness` 独立单调逻辑时钟 `(SeqNo, LogicalNow)` JSONL 事件回放测试框架。
- `pkg/plugin/`：第三方 `nerv-provider-*` 插件 SDK 与 `nerv-plugin-conformance` 测试套件。
- `internal/server/` & `web/` → `internal/webui/`（Step 4 落地）：只读/受控 REST + WebSocket 观测 API 与 `go:embed` 内嵌 Vue 3 驾驶舱。
- `providers/{github,sofa}/`（Step 2–3 首批落地）、`providers/{typesafe,r42,erya}/`（Step 5–6 按需落地）及 `providers/nib/`（Step 7 随 `nib` 落地）。
- `adapters/nib/`（Step 7 独立子包/子模块）：仅在最后一步依赖稳定后的 `nib/client`，实现 `NibCollectorHost` 与 `NibActionRunner`。
