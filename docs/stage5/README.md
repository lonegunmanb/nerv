# 阶段五（Stage 5）开发总纲：双向全闭环 `sofa PR → CI & Review → CAS 自动合并`（无人值守工厂 1.0 / Step 3）

> **面向开发 Agent 的强制阅读说明**：
> Stage 5 包含 **5 个按序递进的微切片（`033`–`037`，每片严格 `SWU <= 12`）**，完成后即点亮七步路线图的 **Step 3（双向全闭环无人值守软件工厂 1.0，零大模型、零 `nib`、100% 数据库无关）**。在为任一切片执行 `/speckit-specify`、`/speckit-plan`、`/speckit-tasks` 或 `/speckit-implement` 之前，**必须完整阅读本总纲与对应编号的分片蓝图**，严守以下四条铁律：
> 1. **CAS 乐观锁防毫秒级竞态（v2.3 §3.4 规则 4）**：`github_merge_pr` 必须执行“提交前重读远端权威 PR 状态 + `PUT .../merge` 强制携带 `sha = expected_head_sha` + 遇 `409`/`412` 映射 `ActionStatusConflict` 安全中止交回 `gate` 重评 + 只读 `Reconcile`”，严禁无条件盲目合并；
> 2. **独立审查隔离（Anti-Self-Approval）**：`github_pr_review` 必须剔除 PR 作者自身与非最新 `head_sha` 的陈旧/已撤销审查，仅在独立有效审查满足要求且无未解除 `CHANGES_REQUESTED` 时输出 `APPROVED`；
> 3. **插件一致性门禁与零 `nib`/数据库无关**：新增 `pkg/plugin/conformance` 统一守护全部 `providers/*`（防回声、幂等、`Reconcile`、`RequireLocalSafe` 与零明文密钥）；所有代码保持零 SQLite 硬编码、零 `nib` 导入；
> 4. **全量门禁收口**：默认 `go run ./scripts/check-go-quality.go` 保持热态增量 `<= 60s`（三大 TLA+ 证明 0s 跳过）。

---

## 1. Stage 5 边界（做什么 vs 绝对不做什么）

- **Stage 5 目标**：
  1. **补齐 `providers/github` PR 感知与 CAS 合并闭环（`033`–`035`）**：交付 `github_pr_state`（PR 元数据 + 标签 + 单调 `revision`）、`github_checks_rollup`（Commit Check Runs 汇总）+ `github_pr_review`（独立 Reviewer 结论聚合）以及 `github_merge_pr`（携带 `expected_head_sha` 的原子 CAS Squash/Merge/Rebase 与只读 `Reconcile`）；
  2. **插件一致性测试套件（`036`）**：交付 `pkg/plugin/conformance`（`nerv-plugin-conformance`），隔离 `testing` 依赖并一次性验收 `providers/github` 与 `providers/sofa` 全量契约；
  3. **无人值守软件工厂 1.0 端到端集成验收（`037`）**：基于 `httptest` 假 GitHub + 假 `sofa` + 数据库无关 `store.Store` 跑通 `Issue 指令 → sofa 编码提 PR → 乱序到达 PR/CI/Review 聚合 → 409 Conflict 退回重评 → 新 SHA 再次放行 CAS Squash Merge → retire 自动归档` 全链路与冷重启零重发验收。
- **Stage 5 严禁触碰的范围（Out of Scope）**：
  - 不实现 Step 4 WebUI 驾驶舱或 REST/WS 控制面（留给 Stage 6，且须先过 Google Stitch UI Design Gate）；
  - 不实现 Speed 1 `judge`、`NeuronActor` 或 `adapters/nib/`（留给 Step 5–7）。

---

## 2. Stage 5 统一源码目录布局

```text
nerv/
├── providers/
│   └── github/
│       ├── client.go                       # [033-035] 增量扩展 PR / Check Runs / Reviews / Merge REST 方法
│       ├── pr_state.go                     # [033] github_pr_state 轮询器 (单调 revision + 排序标签)
│       ├── pr_checks_review.go             # [034] github_checks_rollup + github_pr_review 独立审查聚合轮询器
│       ├── merge_pr.go                     # [035] github_merge_pr 原子 CAS (expected_head_sha + 409/412 + Reconcile)
│       └── provider.go                     # [033-035] 注册全部 Step 3 Schema 与工厂路由
├── pkg/
│   └── plugin/
│       └── conformance/
│           └── suite.go                    # [036] RunProviderConformance (隔离 testing，自动验收所有 providers/*)
└── internal/
    └── cli/
        └── step3_factory_e2e_test.go       # [037] 无人值守软件工厂 1.0 端到端集成验收 (Issue→sofa→PR→CI/Review→CAS Merge)
```

---

## 3. 微切片依赖顺序与 SWU 审计表（单片严格 `SWU <= 12`）

```mermaid
flowchart LR
    S033["033: github_pr_state 轮询与 revision<br/>(SWU = 11)"] --> S034["034: github_checks_rollup + pr_review<br/>(SWU = 12)"]
    S033 --> S035["035: github_merge_pr 原子 CAS 合并<br/>(SWU = 12)"]
    S034 --> S035
    S034 --> S036["036: pkg/plugin/conformance 套件<br/>(SWU = 10)"]
    S035 --> S036
    S036 --> S037["037: Step 3 软件工厂 1.0 端到端验收<br/>(SWU = 11)"]
```

| 分片 | C | B | L | S | G | SWU | 等级 | 验收测试级别 |
| :---: | :-: | :-: | :-: | :-: | :-: | :-: | :---: | :--- |
| **`033`** | 4 | 3 | 0 | 4 | 0 | **11** | M | Tier 1 (`httptest` PR 列表/单页 ETag/排序标签/单调 `revision` + 5 探针对抗矩阵) |
| **`034`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`httptest` Check Runs 汇总 + 独立 Reviewer 去自审/去陈旧 SHA/防未解 `CHANGES_REQUESTED`) |
| **`035`** | 4 | 3 | 0 | 5 | 0 | **12** | M | Tier 1 (`httptest` 提交前重读 + `expected_head_sha` + `409`/`412` 映射 `Conflict` + `Reconcile` 只读对账) |
| **`036`** | 3 | 3 | 0 | 4 | 0 | **10** | M | Tier 1 (`RunProviderConformance` 一键验收 `providers/github` 与 `providers/sofa` 全量契约) |
| **`037`** | 4 | 2 | 0 | 5 | 0 | **11** | M | Tier 1 (无人值守软件工厂 1.0 全链路：`Issue→sofa→PR→CI/Review→409 重评→CAS Merge→retire` + 冷重启) |
