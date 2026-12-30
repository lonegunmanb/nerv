# 阶段四（Stage 4）开发总纲：数据库无关持久化抽象、本地运行时与 `GitHub → nerv → sofa` 单向闭环（Step 2）

> **面向开发 Agent 的强制阅读说明**：
> Stage 4 包含 **8 个按序递进的微切片（`025`–`032`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的 **Step 2（单向接单闭环 `GitHub → nerv → sofa`，零大模型、零 `nib`）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲与对应编号的分片蓝图**，严守以下四条铁律：
> 1. **严禁写死 SQLite（数据库无关架构）**：核心运行时（`internal/runtime/engine`、`internal/runtime/watch`、`LocalCollectorHost`）及未来 Step 4 WebUI 只能依赖 `internal/store.Store` 抽象接口，绝不直接导入 `modernc.org/sqlite` 或依赖 `*local.SQLiteStore` 具体类型；SQLite 仅作为开发期默认后端实现（未来无缝切换 PostgreSQL 并共用 `RunStoreConformance` 测试套件）；
> 2. **严格执行能力边界与零 `nib` 核心**：`LocalCollectorHost` 与 `LocalActionRunner` 仅允许纯网络 HTTP/gRPC 轮询与有界 API 调用，严禁执行 Shell/子进程/容器/沙箱任务；非 `ExecutionPureNetworkIO` 原语必须经 `spi.RequireLocalSafe` Fail-Closed；零 `nib` 导入；
> 3. **双标记防自激回环与零明文密钥**：所有 GitHub/`sofa` 凭证必须经 `pkg/plugin.SecretResolver` 运行时注入（零明文落盘/日志）；GitHub 防回声必须联合校验可信发送方身份（Bot/App ID）与已登记 `OperationID`；
> 4. **唯一二进制 `cmd/nerv` 与全量门禁收口**：`nerv watch add/list` 与 `nerv server --dev` 全部挂载在唯一二进制 `cmd/nerv` 下；默认 `go run ./scripts/check-go-quality.go` 保持热态增量 `<= 60s`（已验证 TLA+ 模型 0s 跳过）。

---

## 1. Stage 4 边界（做什么 vs 绝对不做什么）

- **Stage 4 目标**：
  1. **数据库无关存储抽象（`025`）**：在 `internal/store/` 冻结 `StateStore`/`CursorStore`/`UnitStore`/`ReminderStore` 组合接口与后端无关 `RunStoreConformance` 套件，将 Stage 1 `005` 的 `SQLiteStore` 扩展为首个合规驱动（零破坏 `005` 既有契约，同时为未来 PostgreSQL 驱动留好 100% 干净接缝）；
  2. **本地纯网络运行时底座（`026`–`028`）**：交付 `LocalCollectorHost`、`LocalActionRunner`、数据库无关实时编排 `Engine`（持久化驱动真实 `GateActor`/`TimeoutActor`/`ReflexActor` + 持久化提醒 + 杀进程冷重启零重发）以及 `.nerv/watches/` 动态一次性神经托管管理器；
  3. **插件 SDK 与首批纯 HTTP Provider（`029`–`031`）**：交付 `pkg/plugin`（密钥注入、双标记防回声、Provider 注册表）、`providers/github`（Issue 评论增量轮询 + 回帖动作）与 `providers/sofa`（幂等 `POST /api/v1/runs`、`GET /api/v1/runs/{run_id}` 轮询与只读 `Reconcile`）；
  4. **守护进程与托管 CLI 入口（`032`）**：在 `cmd/nerv` 下扩展 `nerv watch add/list` 与 `nerv server --dev`（支持 `--db-driver` 工厂装配，默认 `sqlite` 预留 `postgres` 扩展点），基于 `httptest` 假 GitHub/`sofa` 跑通端到端接单与冷重启零重发闭环。
- **Stage 4 严禁触碰的范围（Out of Scope）**：
  - 不实现 PostgreSQL 具体驱动实现（仅冻结 `internal/store` 接口与一致性套件，驱动可随时按需外挂）；
  - 不实现 GitHub PR/Checks/Review 聚合轮询或 `github_merge_pr` CAS 合并（留给 Stage 5 / Step 3）；
  - 不实现 REST/WebSocket WebUI 驾驶舱（留给 Stage 6 / Step 4，且受 Google Stitch UI Design Gate 约束）；
  - 不实现 Speed 1 `judge`、`NeuronActor` 或 `adapters/nib/`（留给 Step 5–7）。

---

## 2. Stage 4 统一源码目录布局

```text
nerv/
├── internal/
│   ├── store/
│   │   ├── store.go                        # [025] 数据库无关接口: StateStore/CursorStore/UnitStore/ReminderStore/Store/Registry
│   │   ├── mem_store.go                    # [025] 轻量纯内存 MemStore (供单测与 Conformance 自检)
│   │   └── storetest/
│   │       └── conformance.go              # [025] 后端无关 RunStoreConformance 一致性测试套件 (隔离 testing 包，SQLite/Postgres 共用)
│   ├── runtime/
│   │   ├── local/
│   │   │   ├── sqlite_store_ext.go         # [025] 扩展 005 SQLiteStore 实现 store.Store 全量接口
│   │   │   ├── collector_host.go           # [026] LocalCollectorHost (纯 HTTP 轮询生命周期/背压/游标/Claim-Check)
│   │   │   └── action_runner.go            # [026] LocalActionRunner (纯网络 HTTP/gRPC 执行 + RequireLocalSafe)
│   │   ├── engine/
│   │   │   ├── reminder.go                 # [027] 基于 store.ReminderStore 的持久化提醒调度器 (耐杀进程重启)
│   │   │   └── engine.go                   # [027] 数据库无关实时编排 Engine (真实三大 Actor + 冷重启恢复)
│   │   └── watch/
│   │       └── manager.go                  # [028] .nerv/watches/ 动态托管、热加载与 retire 自动归档卸载
│   └── cli/
│       ├── watch.go                        # [032] nerv watch add/list 子命令
│       └── server.go                       # [032] nerv server --dev 无头守护进程与 --db-driver 存储工厂
├── pkg/
│   └── plugin/
│       ├── secret.go                       # [029] SecretResolver (环境变量/文件密钥解析 + 零明文日志脱敏)
│       ├── echo.go                         # [029] OriginMarker + OperationMarker 双标记防自激回声工具
│       └── registry.go                     # [029] Provider 插件接口、HTTP 轮询/动作工厂与 Schema 注册表装配
└── providers/
    ├── github/
    │   ├── client.go                       # [030] 纯 net/http GitHub REST 客户端 (ETag/条件请求/限流退避)
    │   ├── issue_comment.go                # [030] github_issue_comment 增量轮询采集器 + github_comment_issue 回帖动作
    │   └── provider.go                     # [030] GitHub Provider 注册与 Step 2 Schema 声明
    └── sofa/
        ├── client.go                       # [031] 纯 net/http sofa API 客户端 (幂等 run_id + envs 注入)
        ├── run_collector.go                # [031] sofa_run_event 状态轮询采集器 + sofa_new_run 动作与 Reconcile
        └── provider.go                     # [031] sofa Provider 注册与 Schema 声明
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S025["025: store.Store 抽象 + SQLite 适配<br/>(SWU = 11)"] --> S026["026: LocalCollectorHost + LocalActionRunner<br/>(SWU = 11)"]
    S025 --> S027["027: 数据库无关实时 Engine + 持久化提醒<br/>(SWU = 12)"]
    S026 --> S027
    S027 --> S028["028: .nerv/watches/ 动态托管与 retire 归档<br/>(SWU = 10)"]
    S026 --> S029["029: pkg/plugin SDK (Secret/Echo/Registry)<br/>(SWU = 10)"]
    S029 --> S030["030: providers/github (Issue 轮询与回帖)<br/>(SWU = 11)"]
    S029 --> S031["031: providers/sofa (Run 创建/轮询/对账)<br/>(SWU = 11)"]
    S028 --> S032["032: cmd/nerv watch & server --dev 闭环<br/>(SWU = 12)"]
    S030 --> S032
    S031 --> S032
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`025`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`RunStoreConformance` 同时跑通 `MemStore` 与 `SQLiteStore` + 5 探针对抗矩阵) |
| **`026`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`LocalCollectorHost` 轮询/背压/游标/4KiB Claim-Check + `LocalActionRunner` Fail-Closed) |
| **`027`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`Engine` 驱动真实三大 Actor + 持久化提醒 + `Close` 冷重启零重发恢复) |
| **`028`** | 3 | 3 | 0 | 4 | 0 | **10** | M | Tier 1 (`.nerv/watches/` 热加载、`retire` 自动归档卸载与重名/损坏文件对抗) |
| **`029`** | 3 | 3 | 0 | 4 | 0 | **10** | M | Tier 1 (`SecretResolver` 零明文泄漏 + 双标记防伪造回声 + Provider 装配注册) |
| **`030`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` 模拟 GitHub REST：ETag/增量游标、双标记防回声、`Reconcile` 对账) |
| **`031`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` 模拟 `sofa`：幂等 `run_id`、`envs` 注入、状态轮询与 `Reconcile`) |
| **`032`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`nerv watch` + `nerv server --dev` 假 GitHub/`sofa` 端到端闭环 + 杀进程恢复) |
