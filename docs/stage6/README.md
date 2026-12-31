# 阶段六（Stage 6）开发总纲：目录权限治理、`reflex` 绝对不应期、观测控制面、内嵌 WebUI 驾驶舱与 `module` 静态展开（Step 4）

> **面向开发 Agent 的强制阅读说明**：
> Stage 6 包含 **9 个按序递进的微切片（`038`–`046`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的 **Step 4（内嵌 WebUI 观测驾驶舱 + REST/WS 控制面 + 类 `erya` 目录权限体系 + `reflex` 绝对不应期 `cooldown` + Terraform 风格 `module` 静态展开与 `nerv init` 远程锁，仍 100% 零 `nib`、零大模型、数据库无关）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲、对应编号的分片蓝图以及 [docs/design/webui/DESIGN.md](../design/webui/DESIGN.md)**，严守以下四条铁律：
> 1. **Google Stitch UI 门禁先于 `web/` 代码**：所有前端实现（`043`–`044`）必须 100% 对齐经用户确认的 [docs/design/webui/DESIGN.md](../design/webui/DESIGN.md)（深海夜航蓝低可视 HUD、倒三角品牌标 `▽`、`4 + 3` 专属几何原语、反射拓扑三零铁律：零堆叠/零穿刺/零交叉）；
> 2. **目录只管组织与可见性，绝不阻断运行**：所有 `ACTIVE` 神经无论处于 `/ops/ci` 还是 `/personal/trading` 均照常生效；目录与神经可见性（`public` / `internal` / `private` + `VaultFence`）在控制面 REST/WS/CLI 强制裁剪，无权直访返回通用 `404` 零信息泄露；Speed 0 Actor 状态机保持 100% 纯净；
> 3. **100% 数据库无关与零 `nib` 核心**：目录、授权与观测 API 仅依赖 `internal/store.Store` 抽象接口（SQLite 与未来 PostgreSQL 共用 `storetest.RunStoreConformance`），严禁硬编码 SQLite 或引入 `nib`；
> 4. **全量门禁收口**：默认 `go run ./scripts/check-go-quality.go` 保持热态增量 `<= 60s`（三大 TLA+ 证明 0s 跳过）。

---

## 1. Stage 6 边界（做什么 vs 绝对不做什么）

- **Stage 6 目标**：
  1. **类 `erya` 目录树与三级权限治理（`038`–`039`）**：在 `internal/store` 扩展数据库无关 `DirectoryStore`（`public`/`internal`/`private` + `VaultFence` + 成员授权），实现纯函数 `internal/authz` 权限裁决器，并升级 `internal/runtime/watch` 支持**磁盘镜像目录树**（`active/ops/ci/<unitID>.nerv.hcl` 自动映射 `/ops/ci`）与跨目录移动；
  2. **`reflex` 激发后绝对不应期 `cooldown`（`039`）**：在 `internal/lang`、`internal/actor/reflex/domain` 与 `internal/runtime/engine` 中落地按 `(reflex, ResourceKey)` 维度的确定性逻辑时钟绝对不应期（窗口内零外部写副作用，记 `SUPPRESSED_COOLDOWN` 计数，免疫上游 `rising` 高频抖动）；
  3. **观测、目录治理、人工裁决 REST 与 `/api/v1/ws` 控制面（`040`–`042`）**：交付 `--dev` 默认本机 Owner + Bearer Token + 视角切换鉴权中间件、目录治理 API、全局总览/拓扑/在途实例/人工裁决 API（二次确认支持「确认已生效 / 标记中止 / 强制单次补发」）、权限裁剪 `/api/v1/ws` 实时脉冲流，并接入 `nerv server --dev --listen`；
  4. **内嵌 Vue 3 驾驶舱（`043`–`044`）**：基于 `web/`（Vue 3 + TypeScript + Vite）构建 `go:embed` 至 `internal/webui` 的单二进制驾驶舱，完整交付 `nerv-01`（神经总览）、`nerv-02`（双模式反射拓扑 + 三零铁律 + 多文件只读 HCL 源码）、`nerv-03`（人话前因后果与人工裁决）与 `nerv-04`（类文件管理器目录与权限台）；
  5. **`module` 块静态展开与 `nerv init`（`045`–`046`）**：在 `internal/lang` 实现本地/远程 `module` 块编译期静态递归展开（`<= 4` 层防环、`for_each`/`output`/`providers` 继承与映射、原生标识符无碰撞扁平化），并通过纯 Go `go-git/v5` 的 `nerv init` + `.nerv/modules.lock.json` LF 归一化 SHA-256 校验保证编译与运行 100% 离线确定性。
- **Stage 6 严禁触碰的范围（Out of Scope）**：
  - 不实现 Speed 1 `judge` 异步池、`providers/typesafe` 或 `NeuronActor`（留给 Step 5–6）；
  - 不实现 `adapters/nib/`（留给 Step 7）。

---

## 2. Stage 6 统一源码目录布局

```text
nerv/
├── internal/
│   ├── store/
│   │   ├── store.go                        # [038] 增量扩展 Visibility/DirectoryRecord/DirectoryGrant/DirectoryStore 与 UnitRecord.{DirPath,Visibility}
│   │   ├── mem_store.go                    # [038] MemStore 实现 DirectoryStore
│   │   └── storetest/conformance.go        # [038] 扩展目录与授权一致性子测试
│   ├── authz/
│   │   └── policy.go                       # [038] 纯函数 EffectiveVisibility (private 硬封壳 + VaultFence) 与 CanRead/CanOperate/CanGovern
│   ├── lang/
│   │   ├── block_external.go               # [039] reflex 块新增可选 cooldown 时长属性
│   │   ├── plan.go                         # [039, 045] PlanExternalNode.CooldownNS + ModulePath + ExpandedSourceFiles
│   │   ├── module_expand.go                # [045] module 块离线递归静态展开、output 与 providers 映射
│   │   └── modfetch/                       # [046] 纯 Go go-git/v5 远程拉取、modules.lock.json 与离线校验器
│   ├── actor/reflex/domain/
│   │   └── reflex.go                       # [039] LastSucceededAt + 绝对不应期 DecisionSuppressedCooldown
│   ├── runtime/
│   │   ├── local/sqlite_store_ext.go       # [038] SQLiteStore 补齐 nerv_directories/nerv_directory_grants 与目录列迁移
│   │   ├── engine/engine.go                # [039] 注入 reflex cooldown 持久化窗口
│   │   ├── engine/observe.go               # [041] 只读拓扑/动作快照与审计先行人工裁决/撤权方法
│   │   └── watch/manager.go                # [039] 磁盘镜像目录树 active/<dir>/<unitID>.nerv.hcl + MoveUnit
│   ├── server/
│   │   ├── middleware.go                   # [040] --dev Owner + Bearer Token + 视角切换鉴权中间件
│   │   ├── dir_handlers.go                 # [040] /api/v1/directories、visibility、vault-fence、grants、/api/v1/units/move
│   │   ├── observe_handlers.go             # [041] /api/v1/overview、/api/v1/units/{id}/topology、/api/v1/actions、人工裁决与撤权
│   │   ├── ws_hub.go                       # [042] 权限裁剪 /api/v1/ws 实时脉冲流广播中心
│   │   └── server.go                       # [042] HTTP/WS Server 装配与内嵌 webui 静态托管
│   ├── webui/
│   │   └── embed.go                        # [043] //go:embed dist/* 单二进制嵌入（支持 dev 回退）
│   └── cli/
│   │       ├── init.go                         # [046] nerv init 远程 module 拉取与锁文件写入
│   │       ├── watch.go                        # [039, 046] watch add/list 增量支持 --dir/--visibility 与离线模块解析
│   │       └── server.go                       # [042, 043, 046] nerv server --dev --listen 挂载 HTTP/WS + WebUI + 模块解析
└── web/                                    # [043-044] Vue 3 + TypeScript + Vite 前端工程 (严格遵循 DESIGN.md)
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S038["038: DirectoryStore + authz 策略<br/>(SWU = 11)"] --> S039["039: reflex cooldown + 镜像目录树<br/>(SWU = 12)"]
    S038 --> S040["040: 鉴权中间件 + 目录治理 REST<br/>(SWU = 11)"]
    S039 --> S041["041: 观测/拓扑/人工裁决 REST<br/>(SWU = 12)"]
    S040 --> S041
    S041 --> S042["042: 权限裁剪 WS 流 + server --listen<br/>(SWU = 11)"]
    S042 --> S043["043: Vue 3 HUD 壳 + nerv-01/04 + embed<br/>(SWU = 12)"]
    S043 --> S044["044: nerv-02 双模式拓扑 + nerv-03 + Step 4 E2E<br/>(SWU = 12)"]
    S041 --> S045["045: lang module 静态展开与 output/providers<br/>(SWU = 12)"]
    S045 --> S046["046: modfetch 远程 Git 锁与 nerv init<br/>(SWU = 11)"]
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`038`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`storetest` 目录/授权一致性 + `authz` `private` 硬封壳/`VaultFence` 全组合矩阵) |
| **`039`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`reflex/domain` 绝对不应期 + `watch` 磁盘镜像目录树/跨目录移动 + `hookspurity` 0 告警) |
| **`040`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`ResponseRecorder` 鉴权/视角切换、目录 CRUD、`VaultFence`、跨目录移动双边 Owner 校验) |
| **`041`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`ResponseRecorder` 总览/拓扑透视/动作裁决二次确认 + 无权 `404` 零信息泄露) |
| **`042`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` 权限裁剪 `/api/v1/ws` 脉冲流 + `nerv server --dev --listen` 启停与优雅关闭) |
| **`043`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (Vitest 组件测试 + `vite build` + `go:embed` 单二进制托管 `nerv-01`/`nerv-04`) |
| **`044`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (Vitest 三零拓扑算法/单实例透视/`nerv-03` 裁决 + Step 4 全链路 E2E 验收) |
| **`045`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (本地递归 `module` 展开 `<=4` 层防环、`for_each`/`output`/`providers`、`[NERV006]` 穿透与 `ReplayHarness`) |
| **`046`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (纯 Go `go-git/v5` 安全拉取、防缓存越界、LF 归一化 SHA-256 篡改 Fail-Closed 与 `nerv init` 离线闭环) |
