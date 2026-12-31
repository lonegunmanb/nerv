# 分片 044：`nerv-02` 三零双模式反射拓扑、`nerv-03` 动作裁决台与 Step 4 端到端闭环验收

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md) §3–§6、[../design/webui/screens/nerv-02-topology.html](../design/webui/screens/nerv-02-topology.html)、[../design/webui/screens/nerv-03-actions.html](../design/webui/screens/nerv-03-actions.html) 以及 [040](./040-server-auth-and-directory-rest-api.md)–[043](./043-webui-vue3-hud-overview-and-directories.md)。
> **前置依赖**：Stage 6（`038`–`043` 全部前置切片）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止通配符）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片补齐驾驶舱剩余两大高密度核心工作区（`nerv-02` 与 `nerv-03`），并以真实单二进制端到端验收闭环正式点亮七步路线图的 **Step 4 里程碑（内嵌 WebUI 驾驶舱 + 目录权限治理 + `reflex` 绝对不应期 + 人工裁决，100% 零 `nib`、零大模型、数据库无关）**：

1. **纯 TypeScript 三零铁律反射拓扑布局引擎（`web/src/topology/layout.ts`）**：
   - **防堆叠（Zero Overlap）**：严格 5 列语义分层（`Col 0 signal` → `Col 1 gate/neuron` → `Col 2 timeout/judge/task` → `Col 3 reflex` → `Col 4 retire`），包围盒强制纳入右上角 `×N` 角标与底标题（列净距 `>= 220px`、同列行净距 `>= 88px`），**`0.00px` 零扰动冻结**（WS 刷新、切换单实例透视、开关检视窗时既有节点坐标绝对不动！）；
   - **防穿刺（Zero Piercing）**：精确几何外轮廓端口锚点、跨列（`dst.col - src.col >= 2`）正交安全走廊绕行（外侧净距 `>= 36px`、`8px` 硬边斜切拐角）、底部专属水平反馈总线（所有 `feedback` 与 `retire` 边从节点底边出线走底泳道，泳道间距 `>= 24px`，绝不横穿主拓扑区！）；
   - **防交叉（Zero / Minimal Crossings）**：Sugiyama 两趟重心排序（Barycenter Ordering）+ `gate` 左侧平直边按上游源节点 `Y` 坐标从上到下分配等距独立输入端口（间距 `>= 14px`）。
2. **`nerv-02` 双模式反射拓扑与多文件只读 HCL 源码工作区（`web/src/views/TopologyView.vue`）**：
   - 左侧统一「神经单元树」（按目录分组；展开选中神经直接挂载其 `*.nerv.hcl` 与 Terraform 风格 `.nerv/modules/<name>/` 子模块树，消除双侧边栏！）+ 顶部主画布视图 Tab：**`反射拓扑图` | `HCL 源码（只读 · N 文件）`**（Tab 徽标展示 `source_files.length` 文件总数；中央全宽只读语法高亮代码区，点击左侧树中任意 `.nerv.hcl` 即可切换并自动切入只读源码视图，严格只读不可编辑）+ 可关闭图元说明条 + **聚合态（`×N`） / 单实例透视（`Instance X-Ray`）双模式切换**（支持 URL `?unit=...&instance=...` 直达与 `✕ 退出透视`）+ 交互 SVG 画布（`signal` 硬边雷达天线、`reflex` `COOLDOWN` 琥珀虚框倒计时、3 类有向边样式、WS `220ms` 脉冲传导点）+ 右侧 `360px` 固定检视窗。
3. **`nerv-03` 动作与人工裁决工作区（`web/src/views/ActionsView.vue`）**：
   - 顶部可清空 `目录 × / 神经 ×` 范围筛选与状态页签（`全部 | 待人工裁决 | 对账中 | 不应期抑制 | 冲突中止 | 已完成`）；
   - 右侧 `360px` 固定检视窗**严禁直接堆砌「六元组因果信封」等内部黑话**，改用清晰人话分块呈现：**① 发生了什么（触发前因与目标动作）**、**② 为何暂停交由人工（不可自动重放/失联风险说明）**、**③ 请您核查的事项与决策依据**（引导核查远端实际状态与业务前提，并明确说明何时选「确认已生效 / 标记中止 / 强制单次补发」）、`cooldown` 剩余时长/抑制次数与历史裁决审计，底层 `OperationID`/`AuthzEpoch`/`Causal` 等技术追踪字段默认折叠在 `▸ 技术追踪字段` 面板内；对 `unknown`/`manual_review` 且 `can_operate == true` 的动作开放裁决（已撤权动作前端同步禁用「强制单次补发」），强制经二次确认模态框校验精确 `confirm_operation_id` 与 `>= 4` 字审计理由后提交 `POST /api/v1/actions/triage`。
4. **路由接入与 Step 4 全链路 Go 端到端验收（`web/src/router.ts`、`internal/cli/step4_e2e_test.go`）**：
   - 替换 `043` 中的 `/topology` 与 `/actions` 占位组件，并基于真实 `nerv server --dev --listen 127.0.0.1:0` + SQLite + `webui.DistFS()` 跑通目录权限、`cooldown` 抑制、视角切换零泄露、人工裁决、紧急撤权与单二进制 SPA 托管全链路验收。

- **绝对禁止事项**：
  - **严禁**引入第三方重量级力导向图库（如 D3 force）破坏 `0.00px` 零扰动冻结与确定性三零几何布局；
  - **严禁**在 `Step 4` E2E 测试中发起任何真实公网请求或引入任何 `nib` 依赖；
  - **严禁**修改 `contracts/actors/` 或打破三大 TLA+ 0s 缓存跳过。

---

## 2. 精确文件清单（共 6 个文件，禁止增删改名）

| 操作 | 相对路径 | 所属端 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Create | `web/src/topology/layout.ts` | Web | 纯函数三零反射拓扑布局引擎（5 列、Sugiyama 重心排序、有序 `gate` 端口、跨列走廊、底部反馈总线与 `0.00px` 坐标冻结） |
| Create | `web/src/views/TopologyView.vue` | Web | `nerv-02` 双模式反射拓扑工作区（目录分组神经树、聚合态↔单实例透视、`COOLDOWN` 显影与原位检视） |
| Create | `web/src/views/ActionsView.vue` | Web | `nerv-03` 动作与裁决台（范围/状态筛选、因果链与 `cooldown` 遥测、二次确认人工裁决模态框） |
| Modify | `web/src/router.ts` | Web | 将 `/topology` 与 `/actions` 路由切换为真实 `TopologyView.vue` 与 `ActionsView.vue` |
| Create | `web/src/__tests__/topology_actions.spec.ts` | Web | Vitest 三零几何数学不变量测试（零重叠/零穿刺/`0.00px` 冻结/零交叉）+ `nerv-02`/`nerv-03` 组件对抗测试 |
| Create | `internal/cli/step4_e2e_test.go` | Go | Step 4 里程碑全链路 E2E 验收（单二进制 SPA + 目录治理 + `cooldown` + 视角裁剪 + 人工裁决 + 5 探针对抗矩阵） |

---

## 3. 保姆级实现细则

### 3.1 `web/src/topology/layout.ts`（确定性三零几何数学约束）

- 冻结几何常量（严格对齐 `DESIGN.md` §4.1）：
  - `NODE_W = 160`、`NODE_H = 76`（含右上角 `×N` 角标与底标题完整外包围盒）、`COL_GAP = 220`（`COL_STRIDE = 380`）、`ROW_GAP = 88`（`ROW_STRIDE = 164`）、`CORRIDOR_MARGIN = 36`、`BUS_LANE_GAP = 24`、`CHAMFER = 8`、`GATE_PORT_GAP = 14`；
- 导出纯函数 `computeTopologyLayout(nodes, edges, prevPositions?: ReadonlyMap<string, { x: number; y: number }>): TopologyLayout`：
  1. **层内排序（防交叉）**：对新增节点按列 `0..4` 分组，执行两趟 Sugiyama 重心排序（前向 `Col 1..4` 按上游连接节点平均序排，反向 `Col 3..0` 微调，稳定 tie-break 按 `node.id` 字典序）；
  2. **坐标冻结与新节点无碰撞插槽（防堆叠 + 零扰动）**：若 `prevPositions?.has(node.id)` 为真，**原封不动复用 `(x, y)`（位移误差 `=== 0.00px`！）**；对同列新增节点，先收集该列当前仍存在于 `nodes` 中的全部已冻结节点 `y` 列表（忽略已删除的陈旧 `prevPositions` ID），再按 Sugiyama 序为每个新节点取满足 `Math.abs(y - occupiedY) >= ROW_STRIDE`（对所有已放置节点成立）的最小整数 `slot = 0, 1, 2, ...`（`y = slot * ROW_STRIDE`），确保任意两节点边到边净距 `gapX = Math.max(a.x - (b.x + NODE_W), b.x - (a.x + NODE_W))` 与 `gapY = Math.max(a.y - (b.y + NODE_H), b.y - (a.y + NODE_H))` 恒满足 `gapX >= 220 || gapY >= 88`（等价于 `|a.x - b.x| >= 380 || |a.y - b.y| >= 164`）；
  3. **真实外轮廓端口与防穿刺正交布线**：
     - `gate` 左侧输入端口：收集全部进入该 `gate` 的前向边，按源节点 `y` 坐标升序排序后在左侧平直边中心对称分布等距端口（间距 `>= 14px`）；
     - 相邻列前向边（`dst.col - src.col === 1`）：从 `src` 右轮廓中点水平出线经单次 `8px` 斜切正交折线接入目标左轮廓端口；
     - 跨列前向边（`dst.col - src.col >= 2`）：若中间列 `src.col+1 .. dst.col-1` 存在节点，计算其垂直包络 `[midMinY, midMaxY]` 并自动选择较近的上外侧 `midMinY - CORRIDOR_MARGIN - lane*16` 或下外侧 `midMaxY + CORRIDOR_MARGIN + lane*16` 水平走廊绕行（`8px` 硬边斜切，零穿刺！）；若中间列为空（0 个节点），直接按标准正交前向边直连（零 `Infinity` 包络异常！）；
     - 同列边（`dst.col === src.col`）：经该列外侧垂直走廊（偏离 `[colX, colX + NODE_W]` 外侧 `CORRIDOR_MARGIN + lane*16`）正交绕行，零穿刺同列节点；
     - 异步反馈边（`edge_kind === "feedback"`）、`retire` 边及任何向左回退边（`dst.col < src.col`）：统一从 `src` 底轮廓中心垂直下探至 `busBaseY + laneIdx * BUS_LANE_GAP`（`busBaseY = maxNodeBottom + 48`）沿底部专属水平总线折返至 `dst` 底轮廓中心，100% 隔离主拓扑区。

### 3.2 `TopologyView.vue`（`nerv-02`）与 `ActionsView.vue`（`nerv-03`）

- **`TopologyView.vue`**：
  - 挂载时先拉取 `GET /api/v1/directories`，对 `active_unit_count > 0` 的目录并行调用 `GET /api/v1/directories/detail?path=<dir>` 构建左侧按目录分组的神经树（100% 严守 `040` 冻结契约，不虚构未契约接口），再拉取选中单元的 `GET /api/v1/units/{id}/topology`（支持 `?unit=&instance=` 查询参数直达）；
  - 维护 `nodePositions = new Map<string, {x, y}>()`：仅当切换 `unitID` 时清空重算；同一单元内接收 WS 刷新、切换「聚合态 ↔ 单实例透视」或展开/收起右侧检视窗时传入 `prevPositions` 实现 `0.00px` 零扰动冻结；
  - 视角切换或返回 `404` 时自动清空陈旧 `unitID`/`instance` 并回退至当前可读的首个活跃单元（或展示空态提示）；
  - 顶部提供 **`反射拓扑图` | `HCL 源码（只读 · N 文件）`** 主画布 Tab 切换（`N = source_files.length`）：展开左侧神经单元树即可直接看到该神经的根 `*.nerv.hcl` 与 `.nerv/modules/<name>/` 子模块树（零双侧边栏！）；点击任意文件即在中央全宽 `#121A26` 轻量词法高亮只读代码区展示（带行号、文件路径、`PlanRev` 与复制按钮，严格只读无编辑器/保存入口），切回「反射拓扑图」时沿用 `nodePositions` 保持 `0.00px` 零扰动；
  - 单实例透视态高亮该实例命中的节点与边，在 `gate` 旁渲染真实槽位进度（如 `3/4`），在 `timeout` 旁渲染实时倒计时，在 `reflex` 处于 `COOLDOWN` 时显影琥珀虚框与 `CD MM:SS` 倒计时。
- **`ActionsView.vue`**：
  - 拉取 `GET /api/v1/directories`（建立 `can_operate` 映射）与 `GET /api/v1/actions`（仅传可选 `dir`/`unit_id`，**不传逗号拼接的 `?status=unknown,manual_review` 以严守 `041` 单枚举契约！**），在前端按状态页签本地分组并同步计算各页签角标计数：`全部`、`待人工裁决`（`unknown | manual_review`）、`对账中`（`reconciling`）、`不应期抑制`（`cooldown`）、`冲突中止`（`conflict_aborted`）、`已完成`（`succeeded | aborted`）；若筛选的 `dir`/`unit_id` 在视角切换后返回 `404`，自动清空对应筛选条件并重新拉取；
  - 右侧固定检视窗直接渲染 `action.triage_guidance`（`trigger_summary` 触发前因、`block_reason` 为何交由人工、`checklist` 核查清单与三项决策依据说明），并将 `operation_id`/`authz_epoch`/`causal` 折叠收纳于 `<details>技术追踪字段</details>`；
  - 对 `unknown`/`manual_review` 项，按钮显隐严格受 `can_operate` 控制（`directoriesByPath.get(action.dir_path)?.can_operate ?? false`，目录缺失时默认 `false` Fail-Closed！）；`action.revoked === true` 时禁用「强制单次补发」按钮并提示「已撤权禁止补发」；三个按钮精确对应 `decision` 枚举 `"confirm_succeeded"` / `"abort"` / `"force_retry"`，点击任一操作打开二次确认弹窗，仅当输入精确 `confirm_operation_id === action.operation_id` 且 `reason.trim().length >= 4` 时允许提交 `POST /api/v1/actions/triage`。

### 3.3 `internal/cli/step4_e2e_test.go`（Step 4 里程碑全链路验收）

- 使用 `cli.Execute` 启动真实 `nerv server --dev --listen 127.0.0.1:0`（SQLite 文件库 + `opts.HTTPClient` 假 GitHub/`sofa` + 嵌入 `webui.DistFS()`），从 stdout 解析 `listening on http://127.0.0.1:<port>` 后发起真实 HTTP + WebSocket 验收请求，验证跨语言编译、存储、权限、`cooldown`、裁决、撤权与单二进制托管 100% 闭环。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`web/src/__tests__/topology_actions.spec.ts`（Vitest，Probe 1–3）**：
   - **Probe 1（三零布局数学不变量与 `0.00px` 冻结）**：构造含跨列直连边（`signal -> reflex`，含中间列非空与为空两类）、同列边、多入边 `gate`（3 个上游 `signal` 故意乱序输入）与底部回执边（`reflex -> gate`、`reflex -> retire`）的复杂图：
     - 数学断言任意两节点外包围盒零重叠，且边到边净距满足 `gapX >= 220 || gapY >= 88`（即 `|a.x - b.x| >= 380 || |a.y - b.y| >= 164`）；
     - 数学断言所有边的正交线段与任意非端点节点外包围盒**零相交（零穿刺！）**；
     - 断言 `gate` 左侧端口严格按上游 `y` 升序排列（零入口交叉），且反馈边全部位于 `busBaseY` 下方独立泳道；
     - 模拟 WS 刷新、向已有冻结列新增节点与切换单实例透视再次调用 `computeTopologyLayout(..., prevPositions)`，断言所有既有节点 `(x, y)` 差值严格 `=== 0` 且新节点无重叠！
   - **Probe 2（`nerv-02` 双模式透视、多文件只读 HCL 源码 Tab、`COOLDOWN` 显影与视角切换 `404` 恢复）**：验证 Tab 显示 `source_files.length` 文件数、切至「HCL 源码」可在多个 `.nerv.hcl` 文件间切换并渲染语法高亮源码且无编辑输入框，切回拓扑图保持 `0.00px` 冻结；验证切换至 `PR #42` 透视后展示缺失槽位、`COOLDOWN` 节点渲染琥珀虚框与倒计时；切换低权限视角遇 `404` 自动回退至可读单元。
   - **Probe 3（`nerv-03` 人话前因后果/核查清单、已撤权禁用补发与二次确认门禁）**：验证右侧检视窗直接展示触发前因、阻断原因与核查清单（`causal` 技术追踪字段默认折叠）；验证 `Viewer` 不见裁决按钮、`revoked: true` 禁用「强制单次补发」、`confirm_operation_id` 不匹配或理由 `< 4` 字禁用提交按钮，确认后精准发送 `POST /api/v1/actions/triage`。
2. **`internal/cli/step4_e2e_test.go`（Go Step 4 里程碑验收，Probe 4 & 5）**：
   - **Probe 4（目录权限 + `cooldown` + 视角切换 REST/WS 零泄露 + 人工裁决/撤权全链路）**：
     - 启动 `nerv server --dev --listen 127.0.0.1:0`（SQLite）；先经 `PATCH /api/v1/directories/settings?path=/` 与 `POST /api/v1/directories` 将 `"/"` 与 `"/ops"` 置为 `public`（严守 `038` 单调收窄规则！），再创建 `/ops/ci`（`public`）与 `/sec/vault`（`private`, `VaultFence: true`）；投放带 `cooldown = "5m"` 的活跃神经并跨目录移动；
     - 触发抖动验证 `GET /api/v1/actions?status=cooldown` 与 `GET /api/v1/units/{id}/topology` 精准呈现 `SUPPRESSED_COOLDOWN`；
     - 携带 `X-Nerv-Act-As-Type: agent` + `X-Nerv-Act-As-ID: bot-1` 同步验证 `/api/v1/overview`、`/api/v1/ws` **精准包含 `/ops/ci` 且彻底剔除 `/sec/vault`**，直访 `/sec/vault` 返回与不存在资源字节级一致的 `404`；
     - 投放一条 `idempotency = "non_replayable"` 的 `reflex` 规则指向返回 `503`/EOF 的假 HTTP 端点（经 `opts.HTTPClient` 注入）自然产生 `PhaseUnknown` 动作 → 验证 `GET /api/v1/actions?status=unknown` 返回该动作 → 执行二次确认 `POST /api/v1/actions/triage`（`decision: "confirm_succeeded"`）收敛终态 → 再执行二次确认 `POST /api/v1/units/{id}/revoke` 验证自动归档；
   - **Probe 5（单二进制 SPA 托管 + 优雅停机 + Stage 6 全量门禁收口）**：
     - 验证 `GET /`、`GET /topology`、`GET /actions`、`GET /directories` 均返回 `200 text/html`，`GET /api/v1/does-not-exist` 返回 JSON `404`；取消 `ctx` `< 2s` 优雅停机返回 `0`；
     - 依次执行 `npm --prefix web run test`、`npm --prefix web run build` 与 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、零 `nib`、零 SQLite 泄漏、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过（**Step 4 里程碑圆满达成！**）。
