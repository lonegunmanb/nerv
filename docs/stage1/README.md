# 阶段一（Stage 1）开发总纲：L0 快速 Go 质检门禁、SPI 协议契约、受控 Actor 运行时与双端 TLA+ 形式化工具链

> **面向开发 Agent 的强制阅读说明**：
> Stage 1 包含 **10 个按序递进的保姆级微切片（`001a`, `001b`, `002`–`009`，每片严格 `SWU <= 12`）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲与对应编号的分片蓝图**，严格按给定的包路径、结构体签名与必测 Red/Adversarial 用例逐字落地，**严禁合并多个分片、严禁往 `cmd/` 下添加任何内部工具、严禁引入 `nib` 依赖或 CGo**。

---

## 1. Stage 1 边界（做什么 vs 绝对不做什么）

- **Stage 1 目标**：构建 `nerv` 专属、零 `nib` 耦合、纯 Go 零 CGo 的 **L0 基础设施层**，为后续 Stage 2（`golden` HCL 编译器与 `[NERV001]`–`[NERV007]`）和 Stage 3（`GateActor`/`TimeoutActor`/`ReflexActor` + `ReplayHarness` + `cmd/nerv`）打好全部地基：
  1. **`<= 60s` 跨平台 Go 质检门禁**（`001a` 纯标准库核心库：`scripts/qualityscope`、`tools/slowtest`、`tools/formallock`；`001b` 总控脚本：`scripts/check-go-quality.go` + `.custom-gcl.yml` 集成 `tmgocheck`），从第 1 批分片起即可运行并持续守护所有后续分片；
  2. **Speed 0 纯度静态门禁 + 协议与三大 SPI 契约**（`tools/hookspurity`、`internal/protocol`、`internal/spi`）；
  3. **单键原子持久化 Actor 运行时与接力总线**（`internal/actorspec`、`internal/actorrt` + `MemHarness`、`internal/relay`）；
  4. **本地零外部依赖持久化与 Claim-Check**（`internal/runtime/local`：`modernc.org/sqlite` 实现 `actorrt` 状态/Outbox 与游标存储 + `LocalCASBlobStore`）；
  5. **受限原生 Go AST 到生产 Go 与标准 TLA+ 的双端同源编译器与缓存验证器**（`tools/specgen`、`internal/tlcrunner`、`tools/tla2tools`、`scripts/verify-tla.go` + `proofs.lock.json`）。
- **Stage 1 严禁触碰的范围（Out of Scope）**：
  - 不编写 `golden` HCL 解析器、`4 + 3` 语言原语或 `[NERV001]`–`[NERV007]`（留给 Stage 2）；
  - 不编写业务 Actor（`GateActor`/`TimeoutActor`/`ReflexActor`/`NeuronActor`）或 `ReplayHarness`（留给 Stage 3）；
  - 不创建顶层 `cmd/` 下的任何二进制（开发期工具一律放在 `tools/` 下通过 `go run ./tools/...` 或 `go test` 调用）；
  - 不引入任何 `nib` 依赖、不引入 CGo、不实现本地 Shell/容器执行器；
  - 不启动 HTTP REST / WebSocket / CLI / MCP / WebUI。

---

## 2. Stage 1 统一源码目录布局

所有 Stage 1 分片共同演进以下目录结构，**禁止自创平级重复包名或改变文件归属**：

```text
nerv/
├── go.mod                                  # [001a] module github.com/lonegunmanb/nerv (pure Go, zero nib)
├── .custom-gcl.yml                         # [001b] golangci-lint v2 custom 插件清单 (集成 github.com/lonegunmanb/tmgocheck)
├── scripts/
│   ├── qualityscope/                       # [001a] PureGoEnv(CGO_ENABLED=0)、增量影响面推导、ExpandReverseDeps 反向依赖闭包与并发重叠规划
│   ├── slow-test-allowlist.txt             # [001a] 显式慢测试白名单 (默认空)
│   ├── check-go-quality.go                 # [001b] 跨平台统一 Go 门禁 (热态增量 <= 60s; LF gofmt + custom-gcl + deadcode JSON + slowtest + formallock + 按需 TLA+)
│   ├── fetch-tla2tools.go                  # [008] 幂等拉取并强校验 tla2tools.jar SHA-256
│   └── verify-tla.go                       # [009] 一键重生成漂移检查 + proofs.lock.json 0s 增量跳过 TLC 验证
├── tools/
│   ├── slowtest/                           # [001a] 解析 go test -json，输出 Top-5 最慢测试并强制单测 <= 15s 预算
│   ├── formallock/                         # [001a] 静态检查所有正向 //go:build formal 测试必须经调用图先查 proofs.lock.json
│   ├── hookspurity/                        # [002] go/analysis HP001-HP005 纯度门禁 (守护 internal/actor/**/domain)
│   │   └── cmd/hookspurity/                # [002] go run ./tools/hookspurity/cmd/hookspurity 入口 (绝不入 cmd/)
│   ├── specgen/                            # [006, 007, 009] ActorSpecIR、go/packages 解析、[SPEC001..007]、gen_go 与 gen_tla
│   │   └── cmd/specgen/                    # [007, 009] go run ./tools/specgen/cmd/specgen 入口 (绝不入 cmd/)
│   ├── tla2tools/                          # [008] tla2tools.jar 路径解析、下载与 SHA-256 校验库
│   └── tla/
│       └── tla2tools.jar                   # [008] 锁定 SHA-256 的官方 TLA+ 工具包 (加入 .gitignore)
└── internal/
    ├── protocol/                           # [002] EventEnvelope、六元组因果信封、三身份/三时间隔离、OutboxEnvelope、WakeEnvelope、AckVerdict
    ├── spi/                                # [002] CollectorHost、ActionRunner、BlobStore 三大零 nib 标准库 SPI 接口
    ├── actorspec/                          # [003] contracts/actors/*_spec.go 专用的零运行时编译期标记原语
    ├── actorrt/                            # [003] 单键 PersistedEnvelope、SaveAtomic(失败 Flush)、FlushHeadOutbox、AckOutbox、MemHarness、with_tla
    ├── relay/                              # [004] 每 Actor 键有序 RelayBus、单飞合并 WakeBus、NewTurnLockedInvoker 与 NewInMemoryBus
    ├── runtime/
    │   └── local/                          # [005] 纯 Go modernc.org/sqlite 持久化适配器 (直接对接 actorrt + 游标) + LocalCASBlobStore(>4KiB Claim-Check)
    └── tlcrunner/                          # [008] 容器化/本机 JVM tlc2.TLC 运行器、LF 归一化 SHA-256 指纹与 proofs.lock.json 0s 缓存
```

> **全局质检统一收口命令**：从分片 `001b` 落地起，任意分片提交前必须执行 `go run ./scripts/check-go-quality.go` 并确保退出码为 `0`（热态增量运行目标 `<= 60s`；`--full` 强制全仓含 `-race` 验收）。

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

> **为什么拆为 `001a` + `001b`**：先在 `001a` 以纯 Go 标准库交付并充分单测 `qualityscope`（含 `ExpandReverseDeps`）、`slowtest` 与 `formallock`（`SWU = 9`）；再在 `001b` 交付 `.custom-gcl.yml` 与 `scripts/check-go-quality.go` 总控自举（`SWU = 8`），避免把 5 个正交子系统塞进同一片。
> **为什么 `005` 依赖 `003`**：让 `internal/runtime/local` 的 SQLite 存储直接实现 `actorrt` 的单键原子持久化接口，避免后续二次适配返工。
> **为什么 `008`（`tlcrunner`）排在 `009`（`gen_tla.go`）之前**：先在 `008` 用最小静态 `.tla/.cfg` 夹具跑通 `tlc2.TLC` 与 `proofs.lock.json` 0s 缓存，随后 `009` 编写 `gen_tla.go` 时就能直接用真实 TLC 做语法、安全性、活性与变异负控验证。

```mermaid
flowchart LR
    S001a["001a: go.mod + qualityscope/slowtest/formallock<br/>(SWU = 9)"] --> S001b["001b: .custom-gcl.yml + check-go-quality.go<br/>(SWU = 8)"]
    S001b --> S002["002: hookspurity + protocol + spi<br/>(SWU = 11)"]
    S002 --> S003["003: actorspec + actorrt/MemHarness<br/>(SWU = 12)"]
    S003 --> S004["004: relay 总线与自调用防死锁<br/>(SWU = 10)"]
    S003 --> S005["005: SQLite Store + LocalCASBlobStore<br/>(SWU = 11)"]
    S003 --> S006["006: specgen IR + 解析 + [SPEC001..007]<br/>(SWU = 11)"]
    S004 --> S007["007: specgen Go 后端 + MemHarness 闭环<br/>(SWU = 12)"]
    S006 --> S007
    S001b --> S008["008: tlcrunner + proofs.lock.json<br/>(SWU = 12)"]
    S007 --> S009["009: specgen TLA+ 后端 + TLC 正负控<br/>(SWU = 12)"]
    S008 --> S009
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`001a`** | 3 | 1 | 0 | 5 | 0 | **9** | M | Tier 1 (`qualityscope` 含反向依赖、`slowtest`、`formallock` 单元与 5 探针对抗单测) |
| **`001b`** | 3 | 3 | 0 | 2 | 0 | **8** | S | Tier 1 (`check-go-quality.go` 编排自举：`--full` + 增量 + 干净树 + `deadcode` 负控验证) |
| **`002`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`analysistest` `HP001`–`HP005` + `protocol` 与 `spi` 契约/对抗测试) |
| **`003`** | 5 | 3 | 0 | 4 | 0 | **12** | M | Tier 1 (`MemHarness` 脏写回滚、前置提醒、`-race` 与 `with_tla`) |
| **`004`** | 4 | 2 | 0 | 4 | 0 | **10** | M | Tier 1 (`NewInMemoryBus` 接力保序、单飞合并、自调用防死锁) |
| **`005`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (纯 Go `modernc.org/sqlite` 原子状态/Outbox/游标 + `LocalCASBlobStore` 4KiB 卸载与防篡改) |
| **`006`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (正例 Stage 切分 + `[SPEC001]`–`[SPEC007]` 全反例表) |
| **`007`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (生成 Actor 编译通过 + `MemHarness` & `InMemoryBus` 闭环) |
| **`008`** | 4 | 2 | 0 | 4 | 2 | **12** | M | Tier 1 (锁指纹与 CRLF 归一化) + TLC 静态 `.tla` 正反夹具与 0s 缓存命中验证 |
| **`009`** | 3 | 3 | 0 | 4 | 2 | **12** | M | Tier 1 (TLA+ 渲染) + TLC 正例 & 4 类负控变异阻断测试 + `verify-tla.go` 漂移检查 |
