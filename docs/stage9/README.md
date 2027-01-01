# 阶段九（Stage 9）开发总纲：`go-plugin` 进程外插件宿主、`laya` ONNX 裁判与 `nib` 分布式沙箱卸载（Step 7 收官）

> **面向开发 Agent 的强制阅读说明**：
> Stage 9 包含 **10 个按序递进的微切片（`060`–`069`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的最终里程碑 **Step 7（`hashicorp/go-plugin` gRPC 进程外插件宿主 + `nerv-provider-github` 独立包装 + `nerv-provider-laya` Go+CGo+ONNX 独立子模块插件 + `task <= 120s` 正式解锁 + `adapters/nib/` 分布式沙箱适配器 + `providers/nib` 自省/逃生舱 + `nib_go_eval`/`nib_rust_eval` 缓存编译评估 + SQLite/PostgreSQL 双引擎与版本化 `nerv db migrate` 一次性迁移子命令）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲、对应编号的分片蓝图以及 [docs/architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3 & §6.2**，严守以下四条铁律：
> 1. **`cmd/nerv` 永久保持 `CGO_ENABLED=0` 纯 Go 与单二进制红线**：`cmd/` 下仅保留 `cmd/nerv` 唯一用户二进制；需要 CGo + ONNX 的 `nerv-provider-laya` 必须独立置于 `plugins/nerv-provider-laya/`（独立 `go.mod`）以 `hashicorp/go-plugin` 子进程运行，绝不污染主仓 `go.mod` 与 `.golangci.yml` `no_cgo` 门禁；
> 2. **核心零 `nib` 导入红线（`depguard` `no_nib_in_core`）**：仅 `adapters/nib/` 允许直接导入 `github.com/lonegunmanb/sofa/nib/...`（及未来独立 `github.com/lonegunmanb/nib`），且 `adapters/nib` 对外导出接口不得泄露任何 `nib` 包类型；`cmd/`、`internal/`、`pkg/`、`providers/` 永久 0 行 `nib` 导入；
> 3. **严格执行卸载与 Fail-Closed**：所有 `ExecutionComplexOffload`（含常驻沙箱采集器、`<= 120s` 只读 `task`、`nib_run_task`、`nib_go_eval`/`nib_rust_eval`）未挂载 `adapters/nib` 时必须返回 `spi.ErrNibRequired` 拒绝本地执行；`non_replayable` 动作在 Worker 失联时必停于 `ActionStatusUnknown` 交人工裁决，绝不盲目重放；
> 4. **零 TLA+ 漂移与门禁耗时预算**：本阶段所有切片 `G = 0`，不修改 `contracts/actors/*_spec.go`；默认 `go run ./scripts/check-go-quality.go` 保持四大 TLA+ 证明 **0s 跳过** 与热态增量 `<= 60s`。

---

## 1. Stage 9 边界（做什么 vs 绝对不做什么）

- **Stage 9 目标**：
  1. **`go-plugin` gRPC 插件协议与 SDK（`060`）**：扩展 `pkg/plugin` 公共 SDK（补齐 `JudgeProvider`、`TaskProvider` 与 `Judge`/`Task` 公共类型别名），交付 `pkg/plugin/rpc`（Protobuf/gRPC 契约、`HandshakeConfig`、`Serve` 服务端与 `Client` 透明适配层）；
  2. **外部插件宿主与 `nerv-provider-github` 包装（`061`）**：落地 `internal/pluginhost`（发现、子进程拉起、健康检查、崩溃隔离重启、凭据代理与优雅回收），并交付 `plugins/nerv-provider-github/` 极薄 `go-plugin` 二进制入口（`cmd/nerv` 现阶段保留内置 `github`，未来可一键剥离）；
  3. **`nerv-provider-laya` Go+CGo+ONNX 独立子模块插件（`062`）**：在 `plugins/nerv-provider-laya/`（独立 `go.mod`）实现 `laya_noul`/`laya_choice`/`laya_score` 与 4 项硬局限守卫（512/1024 token 预算、选项 `<= 48` token 校验、中文 `temperature` 校准、选项基数门禁、`<= 32` 题批处理与 `EndpointLocal`）；
  4. **`task` SPI 与 Engine 锁外接线（`063`）**：冻结 `internal/spi/task.go`（`<= 120s` 硬上限）、`internal/runtime/local/task_runner.go`（Fail-Closed `ErrNibRequired`）与 `internal/runtime/engine/task_wire.go`（锁外执行 + `AuthzEpoch` 过期拦截）；
  5. **`adapters/nib/` 分布式沙箱 SPI 桥接（`064`）**：主仓 `go.mod` 引入 `nib` 客户端（受 `depguard` 仅限 `adapters/nib/` 导入），落地 `NibCollectorHost`（`dedicated:nerv` + Ingress 200-OK 后推游标，禁用 `WSHub`）、`NibActionRunner`/`NibTaskRunner`（确定性 SHA-256 `TaskID` + `RecoveryPolicy`）与 `NibBlobStore`；
  6. **`providers/nib` 双工自省与逃生舱（`065`）**：纯 HTTP/REST 实现 `nib_task_event`/`nib_worker_event`（带递归深度免疫标记 + 本地独立紧急告警逃生通道）与 `nib_run_task`（默认强制 `recovery_policy = "manual"`）；
  7. **`nib_go_eval`（`go.mod`）与 `nib_rust_eval`（`Cargo.toml`）（`066`）**：一等只读沙箱代码评估 `task`，按 `(code_sha256, manifest_sha256, lock_sha256, target_triple, toolchain_version)` 缓存构建产物，编译预热与运行期严格断网（`--offline --frozen`）分离；
  8. **多方言版本化 DB Migration 引擎与 `nerv db migrate` 一次性子命令（`067`）**：交付同时支持 `sqlite` 与 `postgres` 的版本化迁移引擎（`nerv_schema_migrations`、未初始化自动建库、低版本事务递增升级、高版本/校验和漂移 Fail-Closed 阻断），并提供启动前一次性 CLI 子命令 `nerv db migrate` 与只读 `nerv db status`；
  9. **纯 Go PostgreSQL `store.Store` 适配器与全量 CLI 双驱动切换（`068`）**：基于纯 Go `pgx/v5/stdlib`（零 CGo！）实现完整 `internal/store/postgres` 并注册至 `DefaultStoreRegistry()` 与 `DefaultDBOpeners()`，使所有原使用 SQLite 的 CLI/Server 入口均无缝支持 `--db-driver postgres --dsn ...` 与未迁移/低版本启动守卫；
  10. **CLI 终态装配与 Step 7 里程碑 E2E（`069`）**：`cmd/nerv` 装配 `pluginhost`、可选 `--nib-url` 适配器与 SQLite/PostgreSQL 双存储驱动（保持 `--dev` 无 `nib` 单二进制启动），跑通 `go-plugin` 子进程崩溃恢复、假 `nib` 断网/杀容器故障注入、`go_eval`/`rust_eval` 缓存、`nerv db migrate` 与全量门禁收口。
- **Stage 9 严禁触碰的范围（Out of Scope）**：
  - 不修改四大核心 Actor 的 TLA+ 规约（`Gate`/`Timeout`/`Reflex`/`Neuron`）；
  - 不在 `nerv` 进程内嵌任何 `nib` 服务端、容器运行时、Go/Rust 编译器或 ONNX C++ 运行时；
  - 不强制剥离 `cmd/nerv` 既有内置 `providers/github`（留待后续一键切换）。

---

## 2. Stage 9 统一源码目录布局

```text
nerv/
├── pkg/
│   └── plugin/
│       ├── registry.go                     # [060] 增量导出 Judge/Task 公共别名与可选 JudgeProvider/TaskProvider 接口
│       └── rpc/
│           ├── proto/provider.proto        # [060] go-plugin gRPC Protobuf 定义（含生成 .pb.go）
│           ├── plugin.go                   # [060] HandshakeConfig、GRPCPlugin、Serve() 与 BlockSchema 编解码
│           ├── server.go                   # [060] gRPC 服务端适配器（8 RPC + StaticSecretResolver）
│           ├── client.go                   # [060] gRPC 客户端适配器（透明实现 Provider/JudgeProvider/TaskProvider）
│           └── plugin_test.go              # [060] 内存 bufconn gRPC 编解码、错误映射与取消传播单测
├── internal/
│   ├── pluginhost/
│   │   ├── host.go                         # [061] 外部 go-plugin 发现、拉起、健康检查与优雅回收
│   │   ├── proxy.go                        # [061] managedProvider 代理（generation CAS 锁外有界退避重启）
│   │   └── host_test.go                    # [061] 真实子进程 gRPC Conformance + 崩溃重启对抗测试
│   ├── spi/
│   │   └── task.go                         # [063] TaskRequest/TaskResult/TaskStatus/TaskRunner (<=120s 硬上限)
│   ├── replay/
│   │   └── eval.go                         # [063] 增量支持 plan.Tasks 编译、EvalTaskWhen/Attrs 与 task.* 变量绑定
│   ├── runtime/
│   │   ├── local/task_runner.go            # [063] LocalTaskRunner (恒返 ErrNibRequired Fail-Closed)
│   │   └── engine/task_wire.go             # [063] Engine 锁外 Task 调度、task.*.succeeded 回流与 AuthzEpoch 过期保护
│   ├── store/
│   │   ├── migrate/                        # [067] SQLite/PostgreSQL 版本化迁移引擎与 embed.FS SQL
│   │   └── postgres/                       # [068] 纯 Go pgx/v5/stdlib store.Store 适配器与契约测试
│   ├── server/
│   │   ├── nib_ingress.go                  # [069] POST /api/v1/nib/ingress/{collector_id} 处理器（零 nib 导入）
│   │   └── server.go                       # [069] rootMux 挂载 nib Ingress（绕过控制面 AuthMiddleware）
│   └── cli/
│       ├── db.go                           # [067] nerv db migrate / nerv db status 一次性迁移子命令
│       ├── root.go & server.go             # [067, 068, 069] 注册 postgres/nib、装配 pluginhost 与可选 adapters/nib
│       └── step7_e2e_test.go               # [069] Step 7 全链路 E2E（go-plugin + 假 nib 故障注入 + eval 缓存 + db migrate）
├── adapters/
│   └── nib/                                # 唯一允许 import github.com/lonegunmanb/sofa/nib 的包
│       ├── client.go                       # [064] NibClient 窄接口 + sofa/nib/client 适配 + Adapter 零泄露构造器
│       ├── collector.go                    # [064] NibCollectorHost (dedicated:nerv + Ingress 200-OK 游标)
│       ├── runner.go                       # [064] NibActionRunner & NibTaskRunner (SHA-256 TaskID + RequeueOnWorkerLoss)
│       ├── blob.go                         # [064] NibBlobStore (PresignBlob + HTTP Claim-Check >4KiB 卸载)
│       └── eval_cache.go                   # [066] 编译/运行分离、缓存键与离线执行封装 (go_mod / cargo_toml)
├── providers/
│   └── nib/                                # 0 行 nib Go 包导入（纯 HTTP/REST + ExecutionComplexOffload）
│       ├── client.go & provider.go         # [065] nib_task_event / nib_worker_event (防递归风暴) + nib_run_task
│       ├── emergency.go                    # [065] 独立于 nib 的本地紧急告警逃生通道
│       └── code_eval.go                    # [066] nib_go_eval (go.mod/go.sum) & nib_rust_eval (Cargo.toml/lock)
└── plugins/                                # 独立进程外 go-plugin 二进制目录（与 cmd/nerv 物理隔离）
    ├── nerv-provider-github/               # [061] 极薄 go-plugin 包装入口（一键拆出就绪）
    └── nerv-provider-laya/                 # [062] 独立 go.mod（Go+CGo+ONNX + FakeBackend + 4 项硬局限守卫）
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S060["060: go-plugin gRPC 协议与 SDK<br/>(SWU = 12)"] --> S061["061: pluginhost 宿主 + github 包装<br/>(SWU = 11)"]
    S060 --> S062["062: nerv-provider-laya ONNX 插件<br/>(SWU = 12)"]
    S063["063: task SPI + Engine 锁外接线<br/>(SWU = 12)"] --> S064["064: adapters/nib SPI 桥接<br/>(SWU = 12)"]
    S064 --> S065["065: providers/nib 自省与逃生舱<br/>(SWU = 11)"]
    S064 --> S066["066: nib_go_eval & nib_rust_eval<br/>(SWU = 12)"]
    S065 --> S066
    S067["067: DB Migration 引擎与 nerv db migrate<br/>(SWU = 12)"] --> S068["068: 纯 Go Postgres Store 适配器<br/>(SWU = 12)"]
    S061 --> S069["069: CLI 全装配与 Step 7 故障注入 E2E<br/>(SWU = 12)"]
    S062 --> S069
    S066 --> S069
    S068 --> S069
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`060`** | 4 | 4 | 0 | 4 | 0 | **12** | M | Tier 1 (gRPC 8 RPC 往返、`Signal`/`Reflex`/`Judge`/`Task` 完整覆盖、4 MiB 门禁与 `ctx` 取消传播) |
| **`061`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (真实 `nerv-provider-github` 子进程 `RunProviderConformance`、崩溃自动重启与零凭据泄露) |
| **`062`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (独立 `go.mod`：`noul`/`choice`/`score`、512/1024 截断、温度校准、32 题批处理与 ORT build-tag 守卫) |
| **`063`** | 4 | 3 | 1 | 4 | 0 | **12** | M | Tier 1 (`task <= 120s` 硬上限、`LocalTaskRunner` 恒返 `ErrNibRequired`、`eval.go`/`Engine` 锁外调度与 `AuthzEpoch` 丢弃) |
| **`064`** | 4 | 4 | 0 | 4 | 0 | **12** | M | Tier 1 (`httptest` 假 `nib`：`dedicated:nerv`、Ingress 200-OK 游标、SHA-256 `TaskID`、`RequeueOnWorkerLoss` 与 `depguard`) |
| **`065`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` `nib` 自省事件、递归深度免疫防风暴、本地紧急告警逃生通道与 `nib_run_task` 默认 `manual`) |
| **`066`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`nib_go_eval` `go.mod` & `nib_rust_eval` `Cargo.toml` 缓存键命中、编译预热、运行期 `--offline --frozen`) |
| **`067`** | 4 | 3 | 1 | 4 | 0 | **12** | M | Tier 1 (SQLite 空库初始化、v1→v2 递增升级、旧库兼容、高版本/校验和漂移阻断与 `nerv db migrate/status` CLI) |
| **`068`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`pgx/v5` 纯 Go Postgres 适配、SQL 方言/占位符契约、全 CLI `--db-driver postgres` 与 `//go:build integration` `storetest`) |
| **`069`** | 3 | 4 | 1 | 4 | 0 | **12** | M | Tier 1 (Step 7 全链路：`go-plugin` 子进程 + 假 `nib` 断网/杀容器 + `eval` 缓存 + `db migrate` + 四大 TLA+ 0s 跳过) |
