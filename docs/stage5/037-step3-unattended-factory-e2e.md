# 分片 037：Step 3 无人值守软件工厂 1.0 端到端集成验收

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.2–§5.3 & §5.6 & §6.2、[../stage4/032-cli-watch-and-dev-server.md](../stage4/032-cli-watch-and-dev-server.md) 以及 [033](./033-provider-github-pr-state.md)–[036](./036-plugin-conformance-suite.md)。
> **前置依赖**：Stage 4（`025`–`032`）、Stage 5（`033`–`036`）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=5, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片不新增任何生产代码（零生产耦合、零绕过），以一套高保真、毫秒级、零公网依赖的状态化 `httptest.NewServer`（模拟 GitHub REST + 模拟 `sofa` REST）贯通全仓唯一二进制入口 `internal/cli.Execute`（`validate` → `plan` → `watch add` → `server --dev`），完成七步路线图 **Step 3（双向全闭环无人值守软件工厂 1.0，零大模型、零 `nib`、100% 数据库无关）** 的最终里程碑验收：

1. **端到端双向闭环验证**：完整串联 `GitHub Issue 评论指令 → nerv → sofa Run 创建 → 回帖双标记防回声 → sofa 提 PR → 乱序到达 PR/Checks/Review 聚合 → GateActor 半格收敛 → ReflexActor 执行 github_merge_pr 原子 CAS Squash Merge → nerv { retire } 自动归档`。
2. **高危异常与恢复对抗验证**：覆盖毫秒级 `409 Conflict` 退回重评、PR 作者自审剔除、`verify_labels` 摘除零 `PUT .../merge` 拦截、进程内 `PUT .../merge` `502` 失联经只读 `Reconcile` 收敛 `PhaseSucceeded`（零双合并）以及冷重启 `502`（`remoteRef == ""`）严格遵循 `035`/`021` Fail-Closed 收敛 `PhaseManualReview`（零盲目重放、零双合并）。
3. **数据库无关与全量质量门禁收口**：在 `--db-driver=sqlite` 与 `--db-driver=memory --config-dir=<dir>` 双后端下均验证通过，并在单测 `< 15s`（`tools/slowtest`）与全局 `--full` `< 60s` 预算内全绿收口。

- **绝对禁止事项**：
  - **严禁**在本分片修改生产代码以迁就测试（若验收暴露真实缺陷，须先按对应分片契约修复）；
  - **严禁**使用固定 `time.Sleep` 等待异步事件（必须使用 `.nerv.hcl` 短 `poll_interval` + `--watch-sync-interval`/`--reminder-interval` + 带上限超时的事件条件等待，确保每个顶层 `Test*` 远低于 `slowtest` `15s` 预算）；
  - **严禁**发起任何真实公网 HTTP 请求或引入 `nib`/CGo。

---

## 2. 精确文件清单（共 1 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `internal/cli/step3_factory_e2e_test.go` | `cli_test` | 状态化 `httptest` 假 GitHub + 假 `sofa` 桩与 Step 3 无人值守软件工厂 1.0 全链路 5 探针对抗验收测试 |

---

## 3. 保姆级实现细则

### 3.1 状态化 `httptest` 双桩设计（`internal/cli/step3_factory_e2e_test.go`）

- **`fakeGitHubServer`**（受 `sync.Mutex` 保护，供 `-race` 并发安全访问）：
  - 精确覆盖 `030`/`033`/`034`/`035` 全部 8 个 REST 端点：
    - `GET /repos/{owner}/{repo}/issues/comments`（`ListIssueComments`）
    - `POST /repos/{owner}/{repo}/issues/{issue_number}/comments`（`CreateIssueComment`）
    - `GET /repos/{owner}/{repo}/issues/{issue_number}/comments`（`ListCommentsForIssue`）
    - `GET /repos/{owner}/{repo}/pulls`（支持 `state=open` 与 `state=all`）
    - `GET /repos/{owner}/{repo}/pulls/{pull_number}`（`GetPullRequest`）
    - `GET /repos/{owner}/{repo}/commits/{ref}/check-runs`（`ListCheckRunsForRef`）
    - `GET /repos/{owner}/{repo}/pulls/{pull_number}/reviews`（`ListPullReviews`）
    - `PUT /repos/{owner}/{repo}/pulls/{pull_number}/merge`（`MergePullRequest`）
  - 校验 `Authorization: Bearer <token>`、校验 `PUT .../merge` 请求体中的 `sha` 与当前 PR `head_sha`（不匹配返回 `409 Conflict`）、支持按 PR/次数脚本注入 `409` 或“远端置 `merged=true` 但返回 `502 Bad Gateway`”（模拟 `OutcomeLost`），并记录全部调用计数（`CreateCommentCalls`、`MergeCalls`）。
- **`fakeSofaServer`**（受 `sync.Mutex` 保护）：
  - 支持 `POST /api/v1/runs`（校验幂等 `run_id` 与 `envs`，已存在返回 `409`）、`GET /api/v1/runs/{run_id}` 与 `GET /api/v1/runs`，记录 `CreateRunCalls`。
- **拆分为独立顶层 `Test*` 函数**（保证每项测试在 `PureGoEnv` 与 `-race` 下均 `< 3s`，远低于 `slowtest` `15s` 红线）：
  1. `TestStep3Factory_FullLoop_IssueToCASMergeAndRetire`；
  2. `TestStep3Factory_Conflict409_AntiSelfApproval_AndVerifyLabels`；
  3. `TestStep3Factory_OutcomeLost502_ReconcileAndColdRestart_ZeroDoubleMerge`；
  4. `TestStep3Factory_DatabaseAgnosticMemory_AndNoNibFailClosed`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，每项 `< 3s`）

`internal/cli/step3_factory_e2e_test.go`（顶部映射 Probe 1–5）：

1. **Probe 1（全链路双向闭环：`Issue → sofa → PR → 乱序 CI/Review → CAS Merge → retire`）**：
   - 在 `.nerv.hcl` `signal` 块中配置 `poll_interval = "50ms"`，经 `cli.Execute` 依次运行 `nerv validate` → `nerv plan` → `nerv watch add` → `nerv server --dev --watch-sync-interval=50ms --reminder-interval=50ms --trusted-bot-id=nerv-bot`；
   - Issue `#1` 评论 `@themachine fix` → 断言 `fakeSofa.CreateRunCalls == 1`、假 GitHub 收到 1 条双标记回帖且下轮轮询零回声；
   - 假 `sofa` 完成后在假 GitHub 打开 PR `#42`（`head_sha="sha-v1"`、`labels=["非关键路径"]`、`author="sofa-bot"`），以**故意乱序**（先 `github_pr_review` 独立审查 `APPROVED` → 再 `github_checks_rollup` `success` → 最后 `github_pr_state`）释放三路信号 → 断言 `fakeGitHub.MergeCalls == 1`、请求体精确携带 `sha="sha-v1"` & `merge_method="squash"`、PR `#42` 变为 `merged == true`、命中 `retire` 自动归档至 `.nerv/watches/archived/`。
2. **Probe 2（毫秒级 `409 Conflict` 重评 + 反自审 + `verify_labels` 摘除阻断）**：
   - PR `#42` 在 `"sha-v1"` 首次 `PUT .../merge` 遭遇脚本注入的 `409 Conflict`（模拟并发推新提交 `"sha-v2"`）→ 断言 `ReflexActor` 安全中止不盲目重试；
   - 推进 PR `#42` 至 `"sha-v2"` 并先由作者 `"sofa-bot"` 提交自审 `APPROVED` → 断言被 `github_pr_review` 剔除，**`MergeCalls` 不增加**；
   - 独立审查者 `"reviewer-a"` 批准 `"sha-v2"` 且 CI 通过 → 断言第二次 `PUT .../merge` 携带 `sha="sha-v2"` 合并成功；
   - 另起 PR `#43` 在 Read-Before-Act 前摘除 `"非关键路径"` 标签 → 断言 `PUT .../merge` 调用次数严格为 **`0`**。
3. **Probe 3（`PUT .../merge` `502` 失联：进程内对账 `PhaseSucceeded` + 冷重启 `remoteRef == ""` Fail-Closed `PhaseManualReview`，均零双合并）**：
   - **子场景 A（进程内只读对账 + 后续冷重启零重发）**：对 PR `#99`（`"sha-99"`）配置假 GitHub 在首次 `PUT .../merge` 远端置 `merged=true` 并返回 `502` → 保持 `nerv server --dev` 运行，`ReflexActor` 进入 `PhaseReconciling`，经 `ReflexRetryReminder`（`DefaultReflexRetryTTL = 1s`，整场耗时约 `1–2s`）触发同进程 `opTarget[opID]` 命中并执行只读 `GET .../pulls/99` → 收敛 `PhaseSucceeded` 且 **`MergeCalls == 1`**；随后停机并以同一 SQLite `--state-dir` 重启 `nerv server --dev`，确认 `MergeCalls` 仍为 **`1`**（零重发！）；
   - **子场景 B（冷重启前尚无 `RemoteRef` → Fail-Closed 禁盲目重放）**：对 PR `#100`（`"sha-100"`）同样注入 `502` + `merged=true`，在 `PhaseReconciling` 落盘且进程内 `Reconcile` 尚未执行前取消 `serverCtx` 模拟杀进程 → 重启 `nerv server --dev` → `Engine.Recover` 触发 `Reconcile(opID, "")` → 严格遵循 `035` §3.2 / `021` §3.2 返回 `ActionStatusUnknown` 并收敛至 **`PhaseManualReview`**，全过程 **`MergeCalls == 1`（零双合并！）**。
4. **Probe 4（数据库无关 `--db-driver=memory --config-dir=<dir>` 对等性 + 无 `nib` Fail-Closed）**：
   - 经 `nerv server --dev --db-driver=memory --config-dir=<dir>`（遵循 `032` §3.2 不对 `watch add` 使用 `memory` 驱动）跑通完整 PR 自动合并闭环，断言目录中**零 `.db` 文件创建**；
   - 验证含 `task` 块的规则在默认 `--nib=false` 下 `nerv validate` 与 `nerv watch add`（默认 SQLite）均返回退出码 `2`。
5. **Probe 5（Step 1–3 全量终验收口）**：
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 `nib`、零 CGo、唯一 `cmd/nerv`、三大 TLA+ 证明 **0s 缓存跳过**、`slowtest` 全部 `< 15s`、`-race` 全绿且总耗时 `< 60s`（**无人值守软件工厂 1.0 / Step 3 里程碑圆满达成！**）。
