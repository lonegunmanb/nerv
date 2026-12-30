# 分片 035：`providers/github` 原子 CAS PR 合并动作（`github_merge_pr`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.4（规则 4）& §5.3 & §6.2、[../stage4/030-provider-github-issue-step2.md](../stage4/030-provider-github-issue-step2.md) 以及 [033-provider-github-pr-state.md](./033-provider-github-pr-state.md)。
> **前置依赖**：Stage 5（`033` `providers/github` `GetPullRequest`、`034` `ValidateRef`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=5, G=0 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `providers/github` 中交付 Step 3 无人值守软件工厂的核心高危写原语——**`github_merge_pr`**（纯 `net/http`，零 SQLite，零 `nib`，`IdempotencyReconcilable`），100% 落实 v2.3 §3.4 规则 4 与 §5.3 的四步 CAS 乐观锁闭环：

1. **GitHub Merge REST 扩展（`client.go`）**：新增 `MergePRRequest`/`MergePRResult` 与 `MergePullRequest`（`PUT /repos/{owner}/{repo}/pulls/{pull_number}/merge`，强制携带 `sha = expected_head_sha`，校验合法 `merge_method` 仅限 `merge`/`squash`/`rebase`）。
2. **四步 CAS 闭环与防竞态合并（`merge_pr.go`）**：
   - 强制要求非空且合法的 `expected_head_sha`（缺失直接 Fail-Closed 返回 `ActionStatusFailed`，严禁无条件盲目合并！）；
   - **执行前重读（Read-Before-Act）**：先调用 `GetPullRequest` 核验远端权威状态，优先检查 `*RateLimitError`（确保 `403` `X-RateLimit-Remaining: 0` 走重试/对账而非误判致命错！）；若已合并于相同 `expected_head_sha` 幂等返回 `ActionStatusSucceeded`；若 `draft == true`、`state != "open"`、`head_sha != expected_head_sha` 或 **`verify_labels` 中任一必选标签已被摘除**，直接返回 **`ActionStatusConflict`**（零调用 `PUT .../merge`，安全交回 `gate` 重评！）；
   - **原子条件写入**：调用 `PUT .../merge` 携带 `sha = expected_head_sha`；遇 `200 OK && !res.Merged` Fail-Closed 返回 `ActionStatusFailed`（携带 `res.Message`）；遇 **`409 Conflict` / `412 Precondition Failed` / `405 Method Not Allowed`** 精准映射 `ActionStatusConflict`；遇 `*RateLimitError`/`429`/`5xx`/网络错误返回 `error` 触发 `ReflexActor` 只读 `Reconcile`；
   - **只读 `Reconcile` 对账**：优先解析非空 `remoteRef`（畸形立即 Fail-Closed 返回 `ActionStatusUnknown` 禁回退），次查同进程有界 FIFO `opTarget`，冷重启无目标时 Fail-Closed 返回 `ActionStatusUnknown`；调用 `GetPullRequest`（同样优先检查 `*RateLimitError`）精确判定是否已于 `expected_head_sha` 合并成功。
3. **Provider Schema 注册（`provider.go`）**：在 `github.Provider.Schemas()` 注册 `github_merge_pr`（含 `verify_labels` 等 v2.3 §5.3 全量属性）并在 `NewActionHandler` 中路由。

- **绝对禁止事项**：
  - **严禁**省略 `expected_head_sha` 发起无条件 `PUT .../merge`；
  - **严禁**在 `409`/`412`/`405` 时返回 `error` 触发无意义重试（必须返回 `ActionStatusConflict` 让 `ReflexActor` 中止于 `PhaseAborted` 交回 `gate` 重评！）；
  - **严禁**发起真实公网 HTTP 请求或引入 SQLite/`nib`。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `providers/github/client.go` | `github` | 新增 `MergePRRequest`、`MergePRResult` 与 `MergePullRequest`（`PUT .../merge` 强制携带 `sha`） |
| Create | `providers/github/merge_pr.go` | `github` | `github_merge_pr` 动作处理器（Read-Before-Act + `verify_labels`、CAS `PUT .../merge`、`*RateLimitError` 优先与只读 `Reconcile`） |
| Modify | `providers/github/provider.go` | `github` | 在 `Schemas()` 与 `NewActionHandler()` 中注册 `github_merge_pr` |
| Create | `providers/github/merge_pr_test.go` | `github_test` | `httptest.NewServer` 测试：CAS 成功、`409`/`412`/`405`、`verify_labels` 摘除拦截、`403` 限流、`200 && !merged`、`Reconcile` 与 5 探针对抗矩阵 `TestGitHubMergePR_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/github/client.go` 扩展

- `MergePRRequest { ExpectedHeadSHA string; MergeMethod string; CommitTitle string; CommitMessage string }`；
- `MergePRResult { Merged bool; SHA string; Message string }`；
- `MergePullRequest(ctx, owner, repo string, prNumber int64, req MergePRRequest) (MergePRResult, int, error)`：
  - 校验 `prNumber > 0`、`ValidateRef(req.ExpectedHeadSHA)`；`MergeMethod` 为空默认 `"squash"`，仅允许 `{"merge", "squash", "rebase"}`（其余返回错误）；
  - 发送 `PUT /repos/{owner}/{repo}/pulls/{pull_number}/merge`，JSON 体始终包含 `"sha": req.ExpectedHeadSHA` 与 `"merge_method": method`；复用 `Secrets.Resolve`、`4 MiB` 响应体上限、`*RateLimitError`（`429` 及 `X-RateLimit-Remaining: 0` 的 `403`）与零明文错误纪律。

### 3.2 `providers/github/merge_pr.go`

- 块级配置 `cfgJSON`: `{ "repo": "owner/name", "token_ref": "...", "base_url": "...", "merge_method": "squash", "verify_labels": [] }`：
  - 构造期校验：`deps.Secrets == nil` 或空 `token_ref` Fail-Closed；非空 `cfg.MergeMethod` 构造期校验必属 `{"merge","squash","rebase"}`（空默认 `"squash"`）；`deps.Now == nil` 回退 `time.Now`；
- 请求载荷 JSON：`{ "repo": "owner/name", "pr_number": 42, "expected_head_sha": "...", "merge_method": "", "verify_labels": [], "commit_title": "...", "commit_message": "..." }`（`repo`/`merge_method`/`verify_labels` 载荷非空时覆写块级默认；校验 `ValidateRepo`、`pr_number > 0`、**`ValidateRef(expected_head_sha)` 必填**）；
- 内部持有 `sync.Mutex` 保护的幂等有界 FIFO `opTarget`（容量 `4096`，值 `{Repo, PRNumber, ExpectedHeadSHA}`）；每条返回 `spi.ActionReceipt` 均填充 `OperationID` 与 `ObservedAt: now().UTC()`；
- **`Execute(ctx, req)`**：
  1. 校验 `spi.RequireLocalSafe(req.Execution)`；解析并校验载荷（缺 `expected_head_sha` 或非法 `merge_method` 直接返回 `ActionStatusFailed`，零 HTTP 请求！）；
  2. **发 HTTP 前先登记 `opTarget[req.Causal.OperationID]`**；
  3. **Read-Before-Act**：调用 `client.GetPullRequest(ctx, owner, repo, prNumber)`：
     - **先检查 `var rl *RateLimitError; errors.As(err, &rl)`** 以及 `429`/`5xx`/网络错 → 返回 `error`（`OutcomeLost` → 只读对账/重试，确保 `403` 限流不误判为致命错！）；
     - 其余非限流 `4xx`（`400`/`401`/`403`/`404`/`422` 等）→ `ActionStatusFailed`；
     - `200 OK`：
       - 若 `pr.Merged == true && pr.HeadSHA == expectedSHA` → 幂等返回 `ActionStatusSucceeded` + `RemoteRef = fmt.Sprintf("github.github_merge_pr:%s#%d:%s", repo, prNumber, expectedSHA)`；
       - 若 `pr.Merged == true && pr.HeadSHA != expectedSHA`、`pr.State != "open"`、`pr.Draft == true`、`pr.HeadSHA != expectedSHA`，**或 `verify_labels` 中存在任一标签不在 `pr.Labels` 中** → **直接返回 `ActionStatusConflict`（零 `PUT .../merge` 请求！）**；
  4. **原子 CAS 写入**：调用 `client.MergePullRequest(ctx, owner, repo, prNumber, ...)`：
     - **先检查 `errors.As(err, &rl)`** 以及 `429`/`5xx`/网络错 → 返回 `error`（`OutcomeLost` → 只读 `Reconcile`）；
     - `200 OK && res.Merged == true` → `ActionStatusSucceeded` + `RemoteRef`；
     - **`200 OK && !res.Merged`** → Fail-Closed 返回 **`ActionStatusFailed`**（保留 `res.Message`，绝不误报成功或无限重试！）；
     - **`409`/`412`/`405`** → **`ActionStatusConflict`**（交回 `gate` 重评！）；
     - 其余非限流 `4xx` → `ActionStatusFailed`。
- **`Reconcile(ctx, operationID, remoteRef)`**：
  1. 解析目标：若 `remoteRef != ""` 必须精确匹配 `"github.github_merge_pr:<owner>/<repo>#<pr>:<expectedSHA>"` 并校验 `ValidateRepo`/`pr > 0`/`ValidateRef`，**畸形立即 Fail-Closed 返回 `ActionStatusUnknown`（禁回退！）**；否则查 `opTarget[operationID]`；仍未命中（冷重启且 `remoteRef == ""`）返回 `ActionStatusUnknown`；
  2. 调用 `client.GetPullRequest(ctx, owner, repo, prNumber)`：
     - **先检查 `errors.As(err, &rl)`** 以及 `429`/`5xx`/网络错 → 返回 `error`（`ReconcileStillPending`）；
     - 其余非限流 `4xx` → `ActionStatusUnknown`；
     - `200 OK`：
       - `pr.Merged == true && pr.HeadSHA == expectedSHA` → `ActionStatusSucceeded` + `RemoteRef`；
       - `!pr.Merged && pr.State == "open" && !pr.Draft && pr.HeadSHA == expectedSHA` → `ActionStatusFailed`（`ReconcileConfirmedNotExecuted`，允许 `ReflexActor` 按同一 CAS `expected_head_sha` 重试）；
       - 其余（已于不同 SHA 合并、已关闭、变 Draft 或 `head_sha` 已漂移）→ `ActionStatusConflict`（经 `021` 映射 `ReconcileConfirmedNotExecuted`：撤权时直入 `PhaseAborted`，未撤权时重试 `Execute` 经 Read-Before-Act 立即中止于 `PhaseAborted`，零 `PUT .../merge`！）。

### 3.3 `providers/github/provider.go` 扩展

- 在 `Schemas()` 中注册 `github_merge_pr`（`KindReflex`、`Provider: "github"`、`Execution: spi.ExecutionPureNetworkIO`、`Idempotency: spi.IdempotencyReconcilable`，属性 `pr_number`/`expected_head_sha` 必填、`repo`/`merge_method`/`verify_labels`/`commit_title`/`commit_message`/`base_url` 可选、`token_ref` `SecretRef: true`）；在 `NewActionHandler()` 中路由 `"github_merge_pr"`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`providers/github/merge_pr_test.go`（全部基于 `httptest.NewServer` + `deps.HTTPClient`，含 `TestGitHubMergePR_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（四步 CAS 成功闭环、`200 && !merged` Fail-Closed 与毫秒级 `409`/`412`/`405`）**：
   - `GetPullRequest` 返回 `open` + 匹配 `expected_head_sha` + 含 `verify_labels` → `PUT .../merge` 断言携带 `"sha"` 与 `"merge_method": "squash"` → 返回 `ActionStatusSucceeded` + `RemoteRef`；
   - `PUT .../merge` 返回 `200 OK` + `{"merged": false, "message": "blocked"}` → 返回 `ActionStatusFailed` 且保留 `message`；
   - `PUT .../merge` 返回 `409`/`412`/`405` → 精准返回 `ActionStatusConflict`。
2. **Probe 2（Read-Before-Act 拦截漂移/Draft/已关/`verify_labels` 摘除 + 缺失 `expected_head_sha`）**：
   - `GetPullRequest` 返回新 `head_sha`、`draft == true`、`state == "closed"` 或**缺失 `verify_labels` 中 `"非关键路径"` 标签** → 均返回 `ActionStatusConflict` 且**断言 `PUT .../merge` 调用次数为 `0`**；
   - 载荷缺 `expected_head_sha` 或构造/载荷传入非法 `merge_method: "force"` → 失败且零 HTTP 请求。
3. **Probe 3（`403` 限流优先判断、`OutcomeLost` 后只读 `Reconcile` 全分支与冷重启安全）**：
   - `GetPullRequest`/`MergePullRequest` 返回 `403` + `X-RateLimit-Remaining: 0` → 返回 `*RateLimitError`（不误判为 `ActionStatusFailed`/`ActionStatusUnknown`）；普通权限 `403` 仍返回 `ActionStatusFailed`（`Execute`）/ `ActionStatusUnknown`（`Reconcile`）；
   - `PUT .../merge` 返回 `502` → `Reconcile(opID, "")` 命中 `opTarget` 覆盖已合并同 SHA / 未合并同 SHA / 已漂移新 SHA 全分支；全新 handler（冷重启）覆盖 `remoteRef == ""`（`ActionStatusUnknown`）、畸形 `remoteRef`（`ActionStatusUnknown` 零 HTTP）与合法 `remoteRef`。
4. **Probe 4（`ExecutionComplexOffload`、`opTarget` 幂等 FIFO 淘汰与令牌零泄漏）**：
   - `ExecutionComplexOffload` 返回 `spi.ErrNibRequired` 零 HTTP 请求；`opTarget` 超容按 FIFO 淘汰；`401`/`500` 错误文本零明文令牌。
5. **Probe 5（与 `021` `ReflexActor` 联调 + 全局门禁收口）**：
   - 将 `github_merge_pr` 接入真实 `021` `ReflexActor`，验证 `409` 收敛 `PhaseAborted`、`502` 经 `Reconcile` 收敛 `PhaseSucceeded` 并同回合原子 `Emit` `.succeeded`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib` 与全单测 `< 30s` 全绿通过。
