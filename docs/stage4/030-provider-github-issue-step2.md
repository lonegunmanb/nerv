# 分片 030：`providers/github` Step 2（Issue 评论增量轮询、回帖动作与双标记防回声）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §3.4 & §5.2 & §6.2、[026-local-collector-host-and-action-runner.md](./026-local-collector-host-and-action-runner.md) 以及 [029-pkg-plugin-sdk.md](./029-pkg-plugin-sdk.md)。
> **前置依赖**：Stage 1（`002` `protocol`/`spi`）、Stage 2（`010` `lang`）、Stage 4（`029` `pkg/plugin`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片以 **100% 纯 Go 标准库 `net/http`**（零第三方重型 GitHub SDK、零 SQLite、零 `nib`）交付 `providers/github` 的 Step 2 能力，支撑 `GitHub Issue 评论 → nerv → sofa → 回帖登记/超时告警` 单向接单闭环：

1. **纯 `net/http` GitHub REST 客户端（`client.go`）**：经 `plugin.SecretResolver` 解析 `token_ref`（错误与日志 100% 零明文令牌泄漏），支持安全单页 `If-None-Match`（`ETag` / `304 Not Modified`）、同源 `Link: rel="next"` 校验（严禁向跨源 URL 泄漏 `Authorization` 头！）、`Retry-After` / `X-RateLimit-Reset`（`403`/`429`）限流提取与响应体 `4 MiB` 上限防 OOM。
2. **Issue 评论增量轮询与回帖动作（`issue_comment.go`）**：
   - `github_issue_comment`（`signal`，`ExecutionPureNetworkIO`）：解析 `time.Time`（`RFC3339Nano`）比较 `(since, last_id)` 复合水位（杜绝字符串比较误杀小数秒/非 UTC 偏移），冷启动空轮询必落盘基线 `NextCursor`，仅在单页完整且 `since` 未推进时保留 `ETag`；接入 `plugin.EchoGuard` 双因子防回声；
   - `github_comment_issue`（`reflex`，`ExecutionPureNetworkIO`、`IdempotencyReconcilable`）：无论 `deps.Echo` 是否为 `nil` 均强制追加 `plugin.FormatMarkers(originID, operationID)`（`originID` 来自配置或默认 `"nerv"`），仅在 `deps.Echo != nil` 时登记 `RecordOperation`；`Reconcile` 在分页截断、冷重启无 `remoteRef`/`opTarget` 或 `401`/`403`/`404` 歧义时严格 Fail-Closed 返回 `ActionStatusUnknown`（绝不盲目重发重复评论！）。
3. **Provider 注册与 Step 2 Schema 声明（`provider.go`）**：实现 `plugin.Provider` 接口（`Name() == "github"`），导出 `github_issue_comment` 与 `github_comment_issue` 强类型 `lang.BlockSchema`（含 `Provider: "github"`、`Outputs` 声明及 `token_ref` `SecretRef: true`）。

- **绝对禁止事项**：
  - **严禁**引入第三方 GitHub SDK、SQLite 驱动或任何 `nib` 包；
  - **严禁**在本分片实现 PR/Checks/Review 轮询或 `github_merge_pr`（留给 Stage 5 分片 `033`–`035`）；
  - **严禁**在任何 `error` 文本或日志中拼接原始 `token` 明文，或发起真实公网 HTTP 请求（全部单测必须使用 `httptest.NewServer` + `deps.HTTPClient`）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `providers/github/client.go` | `github` | `ClientConfig`、`RateLimitError`、`IssueComment`、`Client`（纯 `net/http` `ListIssueComments`/`CreateIssueComment`/`ListCommentsForIssue`、同源 `Link` 校验与限流解析） |
| Create | `providers/github/issue_comment.go` | `github` | `github_issue_comment` 复合游标轮询器（`time.Time` 水位 + 安全单页 `ETag` + 双标记防回声）与 `github_comment_issue` 动作处理器（含 `Reconcile`） |
| Create | `providers/github/provider.go` | `github` | `Provider` 实现 `plugin.Provider`、`NewProvider()` 与 Step 2 `Schemas()` |
| Create | `providers/github/github_test.go` | `github_test` | `httptest.NewServer` 模拟 GitHub REST：多页清 `ETag`、小数秒/非 UTC 水位、429 `Retry-After`、双标记防回声、`Reconcile` 截断/冷重启与 5 探针对抗矩阵 `TestGitHubProvider_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/github/client.go`（纯 `net/http` + 同源分页与安全响应边界）

- `const DefaultBaseURL = "https://api.github.com"`、`const maxResponseBodyBytes = 4 << 20`（4 MiB）、`const defaultMaxPages = 5`；
- `ValidateRepo(repo string) (owner, name string, err error)`：严格切分恰好 1 个 `"/"`，校验 `owner` 与 `name` 仅含 `[a-zA-Z0-9._-]` 且非 `"."`/`".."`；
- `ClientConfig { BaseURL string; TokenRef string; Secrets plugin.SecretResolver; HTTPClient *http.Client; MaxPages int }`：
  - 构造校验：**`Secrets == nil` 或 `strings.TrimSpace(TokenRef) == ""` 立即 Fail-Closed 返回错误**；`BaseURL` 为空回退 `DefaultBaseURL`，校验 `http`/`https` 并去尾部 `"/"`；`HTTPClient == nil` 回退 `&http.Client{Timeout: 10 * time.Second}`；
  - 每次请求经 `Secrets.Resolve(ctx, TokenRef)` 获取 `SecretValue`，设置 `Authorization: Bearer ` + `sv.Value()`、`Accept: application/vnd.github+json`、`X-GitHub-Api-Version: 2022-11-28`、`User-Agent: nerv-provider-github/0.1`；**错误绝不拼接令牌明文**；
  - 响应体统一经 `io.LimitReader(resp.Body, maxResponseBodyBytes+1)` 读取并在 `defer resp.Body.Close()` 关闭（超 4 MiB 报错）；
  - **跨源 `Link: rel="next"` 拦截**：跟踪 `Link` 下一页 URL 前必须校验其 `Scheme` 与 `Host` 与 `ClientConfig.BaseURL` 100% 一致，跨源立即报错拒绝发送 `Authorization` 头！
  - 状态码处理：`304 Not Modified` 返回 `notModified = true`；`429` 或 `X-RateLimit-Remaining: 0` 的 `403` 解析 `Retry-After` 或 `X-RateLimit-Reset` 返回 `*RateLimitError{RetryAfter: ...}`（下限 `1s`）。
- 三个 REST 方法：
  1. `ListIssueComments(ctx, owner, repo, since, etag string) (comments []IssueComment, singlePageETag string, notModified bool, err error)`：`GET /repos/{owner}/{repo}/issues/comments?sort=updated&direction=asc&per_page=100`（`since != ""` 追加 `&since=`；仅第 1 页附 `If-None-Match: etag`），最多翻 `MaxPages` 页；**仅当响应在单页内完结且无 `Link: rel="next"` 时返回非空 `singlePageETag`，多页或触及 `MaxPages` 截断一律返回 `singlePageETag = ""`！**
  2. `CreateIssueComment(ctx, owner, repo string, issueNumber int64, body string) (IssueComment, int, error)`：`POST /repos/{owner}/{repo}/issues/{issue_number}/comments`；
  3. `ListCommentsForIssue(ctx, owner, repo string, issueNumber int64) (comments []IssueComment, statusCode int, truncated bool, err error)`：`GET /repos/{owner}/{repo}/issues/{issue_number}/comments?per_page=100`（最多翻 `MaxPages` 页；若末页仍含 `Link: rel="next"` 置 **`truncated = true`**）。

### 3.2 `providers/github/issue_comment.go`（`time.Time` 水位、安全 `ETag` 与 Fail-Closed `Reconcile`）

- 复合游标：`type commentCursor struct { Since string \`json:"since"\`; LastID int64 \`json:"last_id"\`; ETag string \`json:"etag,omitempty"\` }`（`Since` 恒以 UTC `time.RFC3339Nano` 规范化输出）；
- **`github_issue_comment` 轮询器**：
  - 从 `spec.ConfigJSON` 解析 `{ "repo": "owner/name", "token_ref": "...", "base_url": "..." }`，校验 `ValidateRepo` 与 `deps.Secrets != nil`（`deps.Now == nil` 回退 `time.Now`）；
  - **冷启动空轮询基线落盘**：当入参 `cursor == ""` 时，置 `reqSince := now.UTC().Truncate(time.Second)`；即使本轮返回 0 条事件，仍必须返回序列化后的基线 `NextCursor`（含 `Since` 及单页无进展时的 `ETag`），杜绝后续空轮询不断前移窗口漏采评论！
  - 解析 `curSince, err := time.Parse(time.RFC3339Nano, cur.Since)`，对每条 `IssueComment` 解析 `c.CreatedAt`/`c.UpdatedAt` 为 `time.Time`：
    - 使用 **`c.UpdatedAt.Before(curSince) || (c.UpdatedAt.Equal(curSince) && c.ID <= cur.LastID)`** 精确过滤已处理评论（彻底避免字符串比较误杀 `.500Z` 或 `+08:00` 评论！）；
    - 按 `c.UpdatedAt.After(nextSince)` 或 `c.UpdatedAt.Equal(nextSince) && c.ID > nextLastID` 单调推进水位；
    - **安全 `ETag` 持久化规则**：仅当 `singlePageETag != ""` **且** `nextSince.Equal(curSince)`（请求 URL `?since=` 未变化且单页完整）时保留 `ETag = singlePageETag`，否则清空 `ETag = ""`（彻底杜绝多页/截断或推进窗口后被 `304` 隐藏后续更新！）；
    - **双标记防回声**：若 `deps.Echo != nil` 且匹配 `IsSelfEcho(c.User.Login, c.Body)` 或 `IsSelfEcho(strconv.FormatInt(c.User.ID, 10), c.Body)`，跳过产出事件但照常推进 `(nextSince, nextLastID)` 水位；
    - 构造合法 `protocol.EventEnvelope`（`Payload` 含 `comment_id`/`issue_number`/`author`/`author_id`/`author_association`/`body`/`html_url`/`created_at`/`updated_at`）。
- **`github_comment_issue` 动作处理器（`IdempotencyReconcilable`）**：
  - `originID` 解析：取 `cfgJSON.OriginID`（非空时须通过标记 ID 校验），为空默认回退 `"nerv"`；`opTarget` 为受 `sync.Mutex` 保护的有界 FIFO 映射（默认容量 `4096`）；每条返回的 `spi.ActionReceipt` 均填充 `OperationID` 与 `ObservedAt: now().UTC()`；
  - **`Execute(ctx, req)`**：
    1. 校验 `spi.RequireLocalSafe(req.Execution)`；
    2. **始终**调用 `plugin.FormatMarkers(originID, req.Causal.OperationID)` 拼至 `body` 末尾（即使 `deps.Echo == nil` 也附加标记保障 `Reconcile` 可靠工作！）；仅当 `deps.Echo != nil` 时在发 HTTP 前调用 `deps.Echo.RecordOperation(req.Causal.OperationID)`；记录 `opTarget[req.Causal.OperationID] = {repo, issueNumber}`；
    3. 调用 `client.CreateIssueComment`：`201` → `ActionStatusSucceeded` + `RemoteRef = fmt.Sprintf("github.github_comment_issue:%s#%d:%d", repo, issueNumber, created.ID)`；`409`/`412` → `ActionStatusConflict`；`400`/`401`/`403`/`404`/`422` → `ActionStatusFailed`；`5xx`/网络错误 → 返回 `error`（触发 `OutcomeLost` → 只读 `Reconcile`）。
  - **`Reconcile(ctx, operationID, remoteRef)`**：
    1. 从 `remoteRef` 或 `opTarget[operationID]` 解析 `(repo, issueNumber)`；**两者皆不可解析（如冷重启 `remoteRef == ""` 且空 `opTarget`）立即 Fail-Closed 返回 `ActionStatusUnknown`**；
    2. 调用 `client.ListCommentsForIssue`：
       - `429`/`5xx`/网络错 → 返回 `error`（`ReconcileStillPending`）；
       - `401`/`403`/`404` → Fail-Closed 返回 `ActionStatusUnknown`；
       - `200` 扫描全部评论 `plugin.ExtractAllMarkers(c.Body)`：命中 `m.OperationID == operationID` → 返回 `ActionStatusSucceeded` + `RemoteRef`；未命中且 **`truncated == true`** → **Fail-Closed 返回 `ActionStatusUnknown`**（绝不触发重复发帖！）；未命中且 `truncated == false` → 返回 `ActionStatusFailed`（`ReconcileConfirmedNotExecuted`）。

### 3.3 `providers/github/provider.go`

- 编译期断言：`var _ plugin.Provider = (*Provider)(nil)`；`Name()` 返回 `"github"`；
- `Schemas()` 返回 2 个通过 `Validate()` 的 `lang.BlockSchema`（均显式设 `Provider: "github"`）：
  1. `KindSignal` / `TypeName: "github_issue_comment"` / `Execution: spi.ExecutionPureNetworkIO`（属性 `repo` 必填、`token_ref` `SecretRef: true`；`Outputs` 声明 `comment_id`/`issue_number`/`author`/`author_association`/`body`）；
  2. `KindReflex` / `TypeName: "github_comment_issue"` / `Execution: spi.ExecutionPureNetworkIO` / `Idempotency: spi.IdempotencyReconcilable`（属性 `issue_number`/`body` 必填、`repo`/`origin_id` 可选、`token_ref` `SecretRef: true`）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`providers/github/github_test.go`（全部基于 `httptest.NewServer` + `deps.HTTPClient`，含 `TestGitHubProvider_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（小数秒/非 UTC 水位、冷启动基线、多页清 `ETag` 与双标记防回声）**：
   - 覆盖 `.500Z` 与 `+08:00` RFC3339 评论及同秒 `id=10, 11` 复合游标零漏采/零重复；冷启动 0 条评论仍输出非空基线 `NextCursor`；
   - 单页无进展保留 `ETag` 并触发 `304 Not Modified`；**多页或触及 `MaxPages` 截断强制清空 `ETag`**，绝不被 Page 1 `304` 隐藏第 2 页更新；
   - 可信 Bot 带登记 `OperationID` 评论被过滤且推进水位；不可信用户伪造相同 `OperationID` 正常产出事件。
2. **Probe 2（路径穿越、跨源 `Link` 拦截、OOM 与令牌零泄漏）**：
   - `ValidateRepo` 拦截 `"../evil/repo"`、`"a/b/c"`；跨源 `Link: rel="next"` 指向另一 Host 时被拦截且绝不发送 `Authorization`；超 `4 MiB` 响应体被拒绝；`401`/`500` 错误文本绝对不含令牌明文。
3. **Probe 3（`429 Retry-After`、`deps.Echo == nil` 标记与 `Reconcile` 全分支）**：
   - `429` + `Retry-After: 7` 返回 `RetryAfter == 7s`；
   - `deps.Echo == nil` 时 `Execute` 仍附加默认 `"nerv"` 标记且后续 `Reconcile` 成功识别返回 `ActionStatusSucceeded`；
   - 新建空 handler（模拟冷重启）：`remoteRef == ""` 返回 `ActionStatusUnknown`，带有效 `remoteRef` 正常扫描收敛；**`ListCommentsForIssue` 触及 `MaxPages` 截断且未命中时返回 `ActionStatusUnknown`**（绝不返回 `ActionStatusFailed`！）；未截断且未命中返回 `ActionStatusFailed`；`409` 返回 `ActionStatusConflict`。
4. **Probe 4（`ExecutionComplexOffload`、`deps.Secrets == nil` Fail-Closed 与 `opTarget` 有界淘汰）**：
   - `ExecutionComplexOffload` 返回 `spi.ErrNibRequired` 零 HTTP 请求；`deps.Secrets == nil` 或空 `token_ref` 构造期报错；`opTarget` 超容按 FIFO 淘汰不泄漏。
5. **Probe 5（`plugin.Registry` → `lang.SchemaRegistry` 编译真实 `.nerv.hcl` + 全局门禁收口）**：
   - 注册 `github.NewProvider()` 编译真实规则通过且明文 `token_ref` 触发 `[NERV006]`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib` 导入与全单测 `< 30s` 全绿通过。
