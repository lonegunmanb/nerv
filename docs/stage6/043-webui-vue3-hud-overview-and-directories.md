# 分片 043：`web/` Vue 3 战术 HUD 壳层、`nerv-01` 总览、`nerv-04` 目录台与 `go:embed` 嵌入

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../design/webui/DESIGN.md](../design/webui/DESIGN.md)（全篇，**Google Stitch UI 门禁已通过**）、[../design/webui/screens/nerv-01-overview.html](../design/webui/screens/nerv-01-overview.html)、[../design/webui/screens/nerv-04-directories.html](../design/webui/screens/nerv-04-directories.html) 以及 [040](./040-server-auth-and-directory-rest-api.md)–[042](./042-server-ws-pulse-and-cli-listen.md)。
> **前置依赖**：Stage 6（`040`–`042` 后端 REST/WS 与 `ServerConfig.StaticFS` 契约冻结）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止通配符）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片严格以经用户确认的 `DESIGN.md` 与 Google Stitch 高保真快照为视觉基准，建立 `web/`（Vue 3 + TypeScript + Vite）前端工程，交付全局 HUD 壳层、`4 + 3` 原语图元库、`nerv-01`（神经总览）与 `nerv-04`（类文件管理器目录与权限台），并通过 `internal/webui` 的 `//go:embed` 集成进全仓唯一二进制 `cmd/nerv`：

1. **视觉 Token、`4 + 3` 图元库与全局 HUD 壳层**：
   - `tokens.css` 100% 落地 `DESIGN.md` §2（深海夜航蓝 `#0F1722`/`#151E2C`、零圆角 `0px`、零霓虹泛光、四角靶框 `┌ ┐ └ ┘`、字重 `>= 400`、`tabular-nums`、`prefers-reduced-motion`）；
   - `PrimitiveGlyph.vue` 精确绘制 7 种专属 `<= 6` 边硬边 SVG 原语（**`signal` 硬边雷达天线**、5 边硬边 `gate`、`timeout ⧖`、`neuron` 四向箭头、`judge ◇`、`task` 靶向准星 + `[⊘ 需 nib]`、`reflex ▣▸` + 琥珀虚线 `COOLDOWN` 绝对不应期框）；
   - `TopHudShell.vue` 实现 `44px` 顶栏（`▽ NERV // 自主神经中枢`、4 大工作区切换、`⌘K` 全局检索、**身份/视角切换器**、存储驱动徽标）+ `360px` 零悬浮遮挡右侧固定检视窗 + 底部 `34px/176px` 可展开 `/api/v1/ws` 实时脉冲抽屉（切换视角/Token 时自动断链重连！）。
2. **`nerv-01` 神经总览（`OverviewView.vue`）**：
   - 左侧可折叠目录树范围筛选器 + 顶部 5 张战术 KPI 读数卡 + 「运行到一半实例雷达」（按紧迫度降序，高亮 `UNKNOWN/MANUAL_REVIEW`、`EXPIRED`、`RECONCILING` 与 `COOLDOWN` 绝对不应期倒计时/抑制次数）+ 右侧固定检视窗原位检视缺失槽位、剩余不应期、一键跳转 `/topology?unit=...&instance=...` 或带二次确认弹窗的紧急撤权（`POST /api/v1/units/{id}/revoke`）。
3. **`nerv-04` 托管神经与目录（`DirectoriesView.vue`）**：
   - 1:1 复刻 `erya` 类文件管理器：左侧活跃目录树（每个目录为活的拖放目标，`private`/`VaultFence` 带红双竖杠 + 锁标）+ 左下角常驻 `🗑 已退役归档库 (N)`；
   - 右侧 4 页签（**不含 HCL 源码预览**，只读 HCL 源码归属 `nerv-02`）：`▽ 目录内神经`（`Ctrl`/`Shift` 多选 + 拖拽跨目录移动调用 `POST /api/v1/units/move`）| `■ 人类成员权限`（展示直授/继承/`VaultFence` 截断，仅 `can_govern` 可编辑）| `▲ Agent / 令牌权限`（UI 层同步禁止为 Agent 选择 `owner`）| `⚙ 目录设置`（`public`/`internal`/`private` 与 `VaultFence` 开关）。
4. **单二进制 `go:embed` 与 `nerv server --listen` 挂载**：
   - `vite.config.ts` 直接产出构建产物至 `../internal/webui/dist`；`internal/webui/embed.go` 使用 `//go:embed all:dist` 导出 `DistFS()`（仓库保留轻量占位 `internal/webui/dist/index.html`，确保未跑 `npm run build` 的纯 Go 环境 `go test ./...` 同样 100% 编译通过！）；
   - `internal/cli/server.go` 将 `webui.DistFS()` 注入 `server.ServerConfig.StaticFS`。

- **绝对禁止事项**：
  - **严禁**引入任何圆角（`border-radius > 0`）、霓虹 `box-shadow` 泛光、`< 400` 细字重或与 `erya` 撞形的正六边形 `gate`；
  - **严禁**在 `043` 实现 `nerv-02` 三零拓扑画布或 `nerv-03` 人工裁决工作台（留给 `044`，本片仅提供占位路由组件以保证 4 导航项零死链）；
  - **严禁**破坏无 Node 环境下的纯 Go 构建与 `go run ./scripts/check-go-quality.go` 门禁。

---

## 2. 精确文件清单（共 19 个文件，禁止增删改名）

| 操作 | 相对路径 | 所属端 | 职责说明 |
| :---: | :--- | :---: | :--- |
| Modify | `.gitignore` | Repo | 忽略 `web/node_modules/` 与 `internal/webui/dist/` 编译产物（保留占位 `index.html`） |
| Create | `web/package.json` | Web | Vue 3、Vue Router 4、TypeScript、Vite、Vitest、`@vue/test-utils`、`happy-dom` 脚本与依赖 |
| Create | `web/tsconfig.json` | Web | 严格 TypeScript 配置（`strict: true`, `noUnusedLocals: true`） |
| Create | `web/vite.config.ts` | Web | 输出至 `../internal/webui/dist`、`/api` 与 `/api/v1/ws` 开发代理与 Vitest `happy-dom` 配置 |
| Create | `web/index.html` | Web | 单页入口 HTML（深海夜航蓝底色防白屏闪烁与字体栈声明） |
| Create | `web/src/styles/tokens.css` | Web | `DESIGN.md` §2 全量 CSS 变量、零圆角/四角靶框/哑光信号色与 `prefers-reduced-motion` |
| Create | `web/src/api/client.ts` | Web | 类型化 REST 客户端（自动注入 Bearer / `X-Nerv-Act-As-*` 头、`401`/`403`/`404` 解析）与 WS 脉冲客户端 |
| Create | `web/src/components/PrimitiveGlyph.vue` | Web | `4 + 3` 几何 SVG 图元组件（含 `COOLDOWN` 琥珀虚框、`[⊘ 需 nib]` 锁态与 `×N` 角标） |
| Create | `web/src/components/TopHudShell.vue` | Web | `44px` 顶栏、`⌘K` 全局检索、视角/Token 切换器、`360px` 固定检视窗插槽与底部 WS 抽屉 |
| Create | `web/src/views/OverviewView.vue` | Web | `nerv-01` 神经总览（目录筛选、5 张 KPI 卡、在途/不应期实例雷达、原位检视与撤权确认弹窗） |
| Create | `web/src/views/DirectoriesView.vue` | Web | `nerv-04` 类文件管理器（活跃目录树、拖拽跨目录移动、已退役归档库与 4 权限/设置页签） |
| Create | `web/src/router.ts` | Web | Vue Router 4 History 路由（`/` 总览、`/topology` 与 `/actions` 内联占位组件、`/directories` 目录台） |
| Create | `web/src/App.vue` | Web | 根组件装配 `TopHudShell`、`RouterView` 与非 `--dev` `401` 令牌输入模态框 |
| Create | `web/src/main.ts` | Web | Vue 应用引导入口与 `tokens.css` 加载 |
| Create | `web/src/__tests__/hud_overview_dirs.spec.ts` | Web | Vitest 组件与契约测试（图元、视角切换与 WS 重连、`nerv-01`、`nerv-04` 权限/移动） |
| Create | `internal/webui/dist/index.html` | Go | 轻量占位入口页（确保无 Node 环境 `go:embed` 100% 可编译，`vite build` 时覆写为真实产物） |
| Create | `internal/webui/embed.go` | Go | `//go:embed all:dist` 与 `DistFS() (fs.FS, error)` 导出 |
| Create | `internal/webui/embed_test.go` | Go | 验证 `DistFS()` 包含 `index.html` 且零路径穿越 |
| Modify | `internal/cli/server.go` | Go | 将 `webui.DistFS()` 注入 `server.ServerConfig.StaticFS` 托管单二进制 WebUI |

---

## 3. 保姆级实现细则

### 3.1 `web/src/api/client.ts`（身份状态 + REST + WS 联动）

- 维护响应式认证与视角状态 `authState`：`mode`（`"dev_owner"` / `"act_as"` / `"bearer"`）、`actAsType`（`"user"`/`"agent"`）、`actAsID`、`bearerToken`、`whoami`（来自 `GET /api/v1/whoami`）；
- `apiFetch<T>(path, init)`：
  - 若 `mode == "bearer"` 注入 `Authorization: Bearer <token>`；
  - 若 `mode == "act_as"` 且 `whoami.dev_mode && whoami.allow_viewpoint_switch` 注入 `X-Nerv-Act-As-Type` 与 `X-Nerv-Act-As-ID`；
  - 统一解析 `ErrorEnvelope`；遇 `401` 触发全局令牌输入回调，遇 `404` 返回明确 `NotFoundError`（视图层统一展示「资源不存在或无权访问」）；
- `PulseSocket`：仅在 `GET /api/v1/whoami` 鉴权成功后才建立同源 `ws(s)://<host>/api/v1/ws`（避免非 `--dev` 未填 Token 时后台 `401` 重连刷屏！）；`bearer` 模式附 `?token=...`，`act_as` 模式附 `?act_as_type=...&act_as_id=...`，支持指数退避重连（`1s -> 8s`），并在 `authState` 切换时立即关闭旧连接按新身份重连，将 `PulseEvent` 写入最近 100 条环形缓冲供底部抽屉渲染。

### 3.2 `PrimitiveGlyph.vue`、`TopHudShell.vue`、`OverviewView.vue`、`DirectoriesView.vue`

- **`PrimitiveGlyph.vue`**：通过 `kind: 'signal' | 'gate' | 'timeout' | 'neuron' | 'judge' | 'task' | 'reflex'` 与 `state`、`cooldownRemainingMs`、`nibMissing`、`badgeCount` 渲染纯硬边 SVG（`shape-rendering="geometricPrecision"`：**`signal` 渲染硬边雷达天线反射盘 + 馈源杆 + 2 道接收波束短弧**；`gate` 严格为 5 边左平直右双斜切多边形 `M6,6 L34,6 L46,20 L34,34 L6,34 Z`；`reflex` 处于 `cooldownRemainingMs > 0` 时叠加 `#DFB564` 虚线外框与 `CD MM:SS` 读数）；
- **`TopHudShell.vue`（`⌘K` 检索与视角切换缓存清理）**：
  - `⌘K` 全局检索仅做**纯前端本地过滤**（检索源为已拉取的权限裁剪数据：`GET /api/v1/directories` 可读目录、`GET /api/v1/overview` 可读神经/在途实例与 4 大工作区路由，**零调用未契约后端搜索接口**）；
  - 每当 `authState`（视角或 Bearer Token）变更时，立即清空并重刷 `⌘K` 本地索引，杜绝从 `dev_owner` 降权后残留泄露 `private` 目录或神经名称！
- **`OverviewView.vue`（`nerv-01`）**：
  - 并行拉取 `GET /api/v1/directories` 与 `GET /api/v1/overview?dir=<selectedDir>`；订阅 `PulseSocket` 变更事件去抖（`300ms`）刷新；
  - **视角切换陈旧目录 `404` 自动恢复**：当 `authState` 变更或 `GET /api/v1/overview?dir=<selectedDir>`（`selectedDir !== "/"`）返回 `404` 时，自动将 `selectedDir` 重置为 `"/"`、清空右侧陈旧检视选中项并重新拉取 `GET /api/v1/overview?dir=/`；
  - 点击雷达任一行在右侧 `360px` 检视窗原位展示实例详情（缺失 `gate` 槽位、`timeout` 倒计时、`reflex` 阶段 + `cooldown` 剩余时长与抑制次数），提供「跳转拓扑透视」与「紧急撤权」：**按钮显隐严格依据 `item.can_operate ?? directoriesByPath.get(item.dir_path)?.can_operate ?? false`**（`Viewer` 不可见），点击弹出二次确认框要求输入精确 `unit_id` 与至少 4 字审计理由后调用 `POST /api/v1/units/{id}/revoke`；
- **`DirectoriesView.vue`（`nerv-04`）**：
  - 左侧树渲染 `GET /api/v1/directories` 并高亮 `private`/`vault_fence` 红双竖杠 + 锁标；**视角变更或 `/directories/detail` 返回 `404` 时**，自动与新返回的可读目录列表对齐 `selectedDir`（回退至首个可读目录或空态）；
  - 支持拖拽单个或 `Ctrl`/`Shift` 多选神经行至任意 `can_govern == true` 的目标目录，调用 `POST /api/v1/units/move`（对逐条移动结果汇总成功/失败提示）；
  - **左下角 `🗑 已退役归档库 (N)` 契约边界**：显示 `GET /api/v1/directories` 返回的 `archived_unit_count`，**绝不作为拖放目标**（退役撤权必须走 `POST /api/v1/units/{id}/revoke` 二次确认门禁）；点击打开只读归档库摘要面板（展示可读已退役计数 `N`、墓碑只读策略说明与前往 `/actions` 查看历史动作回执的快捷跳转，**零调用未契约后端接口**）；
  - 右侧 4 页签严格依 `can_govern` 控制只读与编辑态：无 `can_govern` 时不调用 `GET /api/v1/directories/grants`（展示「需要目录 Owner 治理权限」锁定提示，避免触发无谓 `403`）；`▲ Agent / 令牌权限` 下拉框仅提供 `viewer` / `operator`（彻底禁用 `owner`）。

### 3.3 `internal/webui/embed.go`、`.gitignore` 产物策略与 `internal/cli/server.go`

- **`.gitignore` 与构建产物策略**：在根 `.gitignore` 忽略 `web/node_modules/`、`internal/webui/dist/assets/`、`internal/webui/dist/*.js`、`internal/webui/dist/*.css`、`internal/webui/dist/*.map`；仓库内仅长期提交轻量占位文件 `internal/webui/dist/index.html`（确保无 Node 纯 Go 克隆下 `go test ./...` 与 `check-go-quality.go` 100% 编译通过，且 `npm --prefix web run build` 构建完整包后不产生海量哈希产物脏 diff）；

- `internal/webui/embed.go`：
  ```go
  package webui

  import (
      "embed"
      "io/fs"
  )

  //go:embed all:dist
  var distFS embed.FS

  func DistFS() (fs.FS, error) {
      return fs.Sub(distFS, "dist")
  }
  ```
- `internal/cli/server.go`：当 `--listen != ""` 时调用 `staticFS, err := webui.DistFS()` 注入 `server.ServerConfig.StaticFS`（保持不传 `--listen` 时零额外开销）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`web/src/__tests__/hud_overview_dirs.spec.ts`（Vitest，Probe 1–4）**：
   - **Probe 1（图元几何与 `DESIGN.md` 视觉红线）**：渲染全部 7 种 `PrimitiveGlyph`，断言 `gate` 含 5 顶点多边形（非六边形）、`reflex` 在 `cooldownRemainingMs > 0` 时渲染琥珀虚框与 `CD` 倒计时、`task` 在 `nibMissing` 时渲染 `[⊘ 需 nib]`；
   - **Probe 2（身份/视角切换器、WS 重连、陈旧目录 `404` 恢复与 `⌘K` 清理）**：模拟从 `dev_owner`（选中 `/sec/vault`）切换至 `act_as (agent:bot-1)`，断言后续 `apiFetch` 自动附带 `X-Nerv-Act-As-Type: agent` 与 `X-Nerv-Act-As-ID: bot-1`、`PulseSocket` 以 `?act_as_type=agent&act_as_id=bot-1` 重连、`OverviewView` 遇 `/sec/vault` `404` 自动回退重置为 `selectedDir = "/"`，且 `⌘K` 索引不再残留 `/sec/vault`；
   - **Probe 3（`nerv-01` 总览 KPI、不应期展示与撤权权限/二次确认门禁）**：渲染 `OverviewView` 验证 5 张 KPI、按紧迫度排序及 `COOLDOWN` 抑制次数；验证 `can_operate == false`（`Viewer`）不显示紧急撤权按钮；验证撤权确认框在 `confirm_unit_id` 不匹配或理由不足 4 字时禁用提交按钮，匹配后精准发送 `POST /api/v1/units/{id}/revoke`；
   - **Probe 4（`nerv-04` 目录治理、Agent 禁选 `owner` 与跨目录移动）**：验证无 `can_govern` 时不发 `GET /api/v1/directories/grants` 并展示只读锁态；验证 `▲ Agent` 授权表单绝不提供 `owner` 选项；验证触发目录移动正确调用 `POST /api/v1/units/move`；
2. **Go 单二进制嵌入与质检收口（Probe 5）**：
   - 执行 `npm --prefix web run test` 与 `npm --prefix web run build`（验证真实构建产物写入 `internal/webui/dist/`）；
   - `internal/webui/embed_test.go` 与 `cli/server.go` 联调验证 `GET /` 与 `GET /directories` 从单二进制返回 `200 text/html`、`GET /api/v1/whoami` 返回 `200 application/json`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
