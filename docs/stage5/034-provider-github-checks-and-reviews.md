# 分片 034：`providers/github` CI Checks 与独立 Reviewer 聚合轮询（`github_checks_rollup` + `github_pr_review`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.3 & §6.2 以及 [033-provider-github-pr-state.md](./033-provider-github-pr-state.md)。
> **前置依赖**：Stage 5（`033` `providers/github` `ListPullRequests`/`GetPullRequest`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `providers/github` 中交付 Step 3 自动合并门控所需的两路关键安全感知信号——**`github_checks_rollup`**（CI Checks 汇总）与 **`github_pr_review`**（独立 Reviewer 结论聚合），100% 纯 `net/http`、零 SQLite、零 `nib`：

1. **GitHub 开放 PR / Check Runs / Reviews REST 扩展（`client.go`）**：新增 `ListOpenPullRequests`（`state=open` 防止海量已关 PR 挤出活跃 PR，零破坏 `033` `ListPullRequests`）、`ValidateRef`（严格拦截 `"."`/`".."`）、`ListCheckRunsForRef` 与 `ListPullReviews`（均复用 `030` 同源 `Link` 校验、`4 MiB` 限制、`*RateLimitError` 并返回 `truncated bool`）。
2. **`github_checks_rollup` 确定性 CI 聚合（`pr_checks_review.go`）**：拒绝 `ID <= 0` 的畸形 Check Run，非空 `Name` 按名称保留最高 `ID`（覆盖重跑）、空 `Name` 按 `"#<ID>"` 独立建键防碰撞；零 Check、存在未完成项或 `truncated == true` 一律 Fail-Closed 输出 `"pending"`；任一失败结论输出 `"failure"`；仅当全量完成且无截断、全部属 `{"success","neutral","skipped"}` 时输出 `"success"`。
3. **`github_pr_review` 独立审查安全聚合（`pr_checks_review.go`）**：严格剔除 PR 作者自审（大小写无关）；按 `(SubmittedAt, ID)` 归并每位审查者的最新决定性状态；**仅统计 `CommitID == pr.HeadSHA` 的新鲜 `APPROVED`**，未解除的 `CHANGES_REQUESTED` 持续阻断；分页截断 `truncated == true` 强制 Fail-Closed 为 `"PENDING"`（因截断页可能含 `DISMISSED` 或新裁决，且 `"PENDING"` 同样安全阻断合并）。

- **绝对禁止事项**：
  - **严禁**在本分片实现 `github_merge_pr`（留给 `035`）；
  - **严禁**把 `len(checkRuns) == 0` 或 `truncated == true` 判定为 `"success"`/`"APPROVED"`；
  - **严禁**将 PR 作者本人的 `APPROVED` 或针对旧 `CommitID` 的陈旧 `APPROVED` 计入有效批准。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `providers/github/client.go` | `github` | 新增 `ListOpenPullRequests`、`CheckRun`/`PullReview` DTO、`ValidateRef`、`ListCheckRunsForRef` 与 `ListPullReviews`（含 `truncated bool`） |
| Create | `providers/github/pr_checks_review.go` | `github` | `github_checks_rollup` 与 `github_pr_review` 聚合轮询器（空名防碰撞、反自审、新鲜 SHA、截断 Fail-Closed 与幂等 FIFO 游标） |
| Modify | `providers/github/provider.go` | `github` | 在 `Schemas()` 与 `NewPoller()` 中注册 `github_checks_rollup` 与 `github_pr_review` |
| Create | `providers/github/pr_checks_review_test.go` | `github_test` | `httptest.NewServer` 测试：开放 PR 扫描、CI 重跑/空名/截断、反自审/陈旧 SHA/`CHANGES_REQUESTED` 与 5 探针对抗矩阵 `TestGitHubChecksReview_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/github/client.go` 扩展

- `ValidateRef(ref string) error`：匹配 `^[a-zA-Z0-9._-]{1,128}$`，**显式拒绝 `ref == "."` 与 `strings.Contains(ref, "..")`**（杜绝 RFC 3986 路径段归一绕过！）；
- `ListOpenPullRequests(ctx, owner, repo string) ([]PullRequest, error)`：复用 `033` 的跨页去重与 Fail-Closed PR 字段校验逻辑，查询 `GET /repos/{owner}/{repo}/pulls?state=open&sort=updated&direction=desc&per_page=100`（防止历史已关 PR 饿死活跃 PR，不改动 `033` `ListPullRequests` 签名！）；
- `CheckRun { ID int64; Name string; Status string; Conclusion string; HeadSHA string; CompletedAt *time.Time }`；
- `PullReview { ID int64; UserLogin string; State string; CommitID string; SubmittedAt time.Time }`；
- `ListCheckRunsForRef(ctx, owner, repo, ref string) (runs []CheckRun, truncated bool, err error)`：先校验 `ValidateRef(ref)`，发 `GET /repos/{owner}/{repo}/commits/{ref}/check-runs?per_page=100`（解析 `{ "check_runs": [...] }`，若任一项 `ID <= 0` 返回错误），复用同源 `Link` 校验、`4 MiB` 限制、`*RateLimitError` 与 `MaxPages`（末页仍含 `Link: rel="next"` 置 `truncated = true`）；
- `ListPullReviews(ctx, owner, repo string, prNumber int64) (reviews []PullReview, truncated bool, err error)`：校验 `prNumber > 0`，发 `GET /repos/{owner}/{repo}/pulls/{pull_number}/reviews?per_page=100`（同源 `Link`、`4 MiB`、`*RateLimitError`、`truncated bool`）。

### 3.2 `providers/github/pr_checks_review.go`

- **统一指针配置校验**：`MaxOpenPRs *int`（`nil` 默认 `50`，非 `nil` 且 `<= 0` 构造期报错）、`MinApprovals *int`（`nil` 默认 `1`，非 `nil` 且 `<= 0` 构造期报错，同时精准拦截显式 `0` 与负数！）；两轮询器均调用 `client.ListOpenPullRequests`，按 `pr.Number` 升序最多扫描 `maxOpenPRs` 个 PR；遇 `*RateLimitError` 立即中止并透传 `PollResult{RetryAfter: rl.RetryAfter}, rl`（不推进游标）；
- **共享游标与单调 `revision`**：幂等有界 FIFO 游标（容量 `4096`，畸形 JSON 报错、原地更新不重复追加 `Order`）；每次某 PR 的 `sig` 变化时置 `rev = prev.Rev + 1`（首次为 `1`），`OccurredAt` 取局部拷贝 `occ := pr.UpdatedAt.UTC()`；
- **`github_checks_rollup` 聚合逻辑**：
  1. 去重键：`k := strings.TrimSpace(r.Name)`；若 `k == ""` 则置 `k = fmt.Sprintf("#%d", r.ID)`（防止未命名 Check Run 互相覆盖隐藏失败！），同键保留最高 `ID`；
  2. 统计 `total`/`passed`/`failed`/`pending` 并判定 `conclusion`：
     - `truncated == true` 或 `len(deduped) == 0` → `"pending"`；
     - 任一项 `strings.ToLower(Status) != "completed"` → `"pending"`；
     - 任一项 `strings.ToLower(Conclusion)` 不在 `{"success", "neutral", "skipped"}` → `"failure"`；
     - 其余 → `"success"`；
  3. `sig := fmt.Sprintf("%s|%s|%d|%d|%d", pr.HeadSHA, conclusion, passed, failed, pending)` 变化时发射 `protocol.EventEnvelope`（`Payload` 含 `pr_number`/`head_sha`/`conclusion`/`total_checks`/`passed_checks`/`failed_checks`/`pending_checks`/`revision`）。
- **`github_pr_review` 独立审查聚合逻辑**：
  1. 按 `(SubmittedAt, ID)` 升序遍历 `reviews`：跳过空白 `UserLogin`、跳过 `strings.EqualFold(r.UserLogin, pr.Author)`（反自审），忽略 `COMMENTED`/`PENDING`；
  2. 按小写化 `UserLogin` 记录每位审查者最新决定性裁决：`DISMISSED` 清除活跃态；`CHANGES_REQUESTED` 计入活跃阻断；`APPROVED` **仅当 `r.CommitID == pr.HeadSHA`** 计入有效批准并加入 `reviewers`（去重、字典序排序、非 `nil` `[]string`）；
  3. 判定 `verdict`：`truncated == true` → `"PENDING"`（Fail-Closed）；否则 `changesRequested > 0` → `"CHANGES_REQUESTED"`；否则 `approvals >= minApprovals` → `"APPROVED"`；否则 → `"PENDING"`；
  4. `sig := fmt.Sprintf("%s|%s|%d|%d|%s", pr.HeadSHA, verdict, approvals, changesRequested, strings.Join(reviewers, ","))` 变化时发射 `protocol.EventEnvelope`（`Payload` 含 `pr_number`/`head_sha`/`verdict`/`approvals`/`changes_requested`/`reviewers`/`revision`）。

### 3.3 `providers/github/provider.go` 扩展

- 在 `Schemas()` 中注册（均 `Provider: "github"`、`KindSignal`、`Execution: spi.ExecutionPureNetworkIO`）：
  1. `github_checks_rollup`：属性 `repo` 必填、`base_url`/`max_open_prs` 可选、`token_ref` `SecretRef: true`；`Outputs`：`pr_number`/`head_sha`/`conclusion`/`total_checks`/`passed_checks`/`failed_checks`/`pending_checks`/`revision`；
  2. `github_pr_review`：属性 `repo` 必填、`min_approvals`/`max_open_prs`/`base_url` 可选、`token_ref` `SecretRef: true`；`Outputs`：`pr_number`/`head_sha`/`verdict`/`approvals`/`changes_requested`/`reviewers`/`revision`；
- 在 `NewPoller()` 路由 `"github_checks_rollup"` 与 `"github_pr_review"`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`providers/github/pr_checks_review_test.go`（全部基于 `httptest.NewServer` + `deps.HTTPClient`，含 `TestGitHubChecksReview_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（开放 PR 扫描、CI 重跑覆盖、空名防碰撞、零 Check 与截断 Fail-Closed）**：
   - 验证两轮询器调用 `state=open` 而非 `state=all`；
   - 同名 Check `"unit-test"` 先 `id=1 failure` 后重跑 `id=2 success` → 保留 `id=2` 输出 `"success"`；**两条空名 Check（`id=1 failure` + `id=2 success`）不互相覆盖，准确输出 `"failure"`**；
   - `len(check_runs) == 0` → `"pending"`；`Link: rel="next"` 触及 `MaxPages` 截断即使前页全绿 → 强制 `"pending"`。
2. **Probe 2（反自审、陈旧 SHA、`CHANGES_REQUESTED` 阻断与 `DISMISSED` 解除）**：
   - PR 作者本人（`"Alice"` vs `"alice"`）提交 `APPROVED` → 被剔除，输出 `"PENDING"`；
   - 独立审查者对旧 SHA `APPROVED`，PR 推新 `head_sha` → 陈旧批准失效，输出 `"PENDING"`；
   - A 给新 SHA `APPROVED`、B 给旧 SHA `CHANGES_REQUESTED` → 输出 `"CHANGES_REQUESTED"`；B 被 `DISMISSED` 后 → 输出 `"APPROVED"`（`reviewers == ["a"]`）；`ListPullReviews` 截断 → 强制 `"PENDING"`。
3. **Probe 3（幂等 FIFO 游标去重、单调 `revision` 与 `429 Retry-After`）**：
   - 状态未变二次轮询产出 0 事件；`429` + `Retry-After: 6` 透传 `RetryAfter == 6s` 且不推进游标；畸形游标 JSON 报错。
4. **Probe 4（`ValidateRef` 拦截 `"."`、`*int` 拦截 `0`/`-1`、跨源 `Link` 与 OOM）**：
   - `ValidateRef` 拦截 `"."`、`"../main"`、`"a/b"`、空串；`min_approvals` 与 `max_open_prs` 传 `0` 与 `-1` 均构造期报错（省略默认 `1` 与 `50`）；`CheckRun.ID <= 0` 报错；超 `4 MiB` 与跨源 `Link` 拦截。
5. **Probe 5（与 `016` `gate/domain` 联调 + 全局门禁收口）**：
   - 将 `github_pr_state` + `github_checks_rollup` + `github_pr_review` 产出的事件按 `3! = 6` 种乱序喂入 `gate/domain` 断言唯一收敛；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib` 与全单测 `< 30s` 全绿通过。
