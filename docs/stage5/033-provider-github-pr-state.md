# 分片 033：`providers/github` PR 状态与标签聚合轮询（`github_pr_state`）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.3 & §5.3 & §6.2 以及 [../stage4/030-provider-github-issue-step2.md](../stage4/030-provider-github-issue-step2.md)。
> **前置依赖**：Stage 4（`029` `pkg/plugin`、`030` `providers/github`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `providers/github` 中增量交付 Step 3 的第一块感知原语 **`github_pr_state`**（纯 `net/http`，零 SQLite，零 `nib`），为 v2.3 §5.3 `gate "pr_auto_merge"` 提供携带确定性单调 `revision` 与规范排序标签的 PR 快照事件流：

1. **GitHub PR REST 客户端扩展（`client.go`）**：新增 `PullRequest` DTO、`ListPullRequests`（`GET /repos/{owner}/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100`，复用 `030` 同源 `Link` 校验、`4 MiB` 上限、单页安全 `ETag` 与 `429 Retry-After`，跨页按 `pr.Number` 去重保留较新 `UpdatedAt`，并对 `number <= 0`/缺失或零值 `updated_at`/空 `head_sha` 严格 Fail-Closed）与 `GetPullRequest`（供 `034`/`035` 复用）。
2. **`github_pr_state` 轮询器与单调 `revision` 生成（`pr_state.go`）**：采用幂等有界 FIFO 游标（容量 `4096`，畸形 JSON 报错、原地更新不重复追加 `Order`）；`304 Not Modified` 快路径完整保留既有 `ETag`/`Seen`/`Order`；标签字典序去重排序；仅在状态或摘要变化时发射事件并产出严格单调递增 `revision`（`max(prevRev+1, uint64(updatedAt.UnixMicro()))`），确保 `gate.merge` 的 `latest_by_revision` 在任意乱序下 100% 收敛。
3. **Provider Schema 注册（`provider.go`）**：在 `github.Provider.Schemas()` 注册 `github_pr_state`（含 `base_url` 与全部 11 个 `Payload` 输出字段声明）并在 `NewPoller` 中路由。

- **绝对禁止事项**：
  - **严禁**在本分片实现 Check Runs / Reviews 轮询或 `github_merge_pr`（分别留给 `034` 与 `035`）；
  - **严禁**破坏 `030` 既有的 `github_issue_comment` 与 `github_comment_issue` 契约；
  - **严禁**在任何测试中发起真实公网 HTTP 请求（全部使用 `httptest.NewServer` + `deps.HTTPClient`）。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `providers/github/client.go` | `github` | 新增 `PullRequest` DTO、`ListPullRequests`（跨页去重 + Fail-Closed 字段校验 + 单页 `ETag`）与 `GetPullRequest` |
| Create | `providers/github/pr_state.go` | `github` | `github_pr_state` 轮询器（幂等有界 FIFO 游标、`304` 保留 `ETag`、排序标签、单调 `revision` 与 `EventEnvelope` 构造） |
| Modify | `providers/github/provider.go` | `github` | 在 `Schemas()` 与 `NewPoller()` 中注册 `github_pr_state` |
| Create | `providers/github/pr_state_test.go` | `github_test` | `httptest.NewServer` 测试：PR 跃迁、标签排序、同微秒 `revision`、`304` 保留 `ETag`、畸形字段拦截与 5 探针对抗矩阵 `TestGitHubPRState_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `providers/github/client.go` 扩展

- `PullRequest` DTO（切片零 `omitempty`）：
  ```go
  type PullRequest struct {
      Number    int64
      State     string    // "open" | "closed"
      Merged    bool      // 由 merged_at != nil 推导
      Draft     bool
      HeadSHA   string
      HeadRef   string
      BaseRef   string
      Author    string
      Labels    []string  // 字典序去重排序，非 nil
      UpdatedAt time.Time // UTC
  }
  ```
- **强制 Fail-Closed 校验**（`ListPullRequests` 与 `GetPullRequest` 共用）：若 `pr.Number <= 0`、`updated_at` 缺失/零值/不可解析、或 `strings.TrimSpace(pr.HeadSHA) == ""`，立即返回错误（绝不推进游标或向 `gate` 投毒！）；所有 `UpdatedAt` 归一化为 UTC。
- `ListPullRequests(ctx, owner, repo, etag string) (prs []PullRequest, singlePageETag string, notModified bool, err error)`：
  - 请求 `GET /repos/{owner}/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100`（仅第 1 页带 `If-None-Match: etag`）；
  - 复用 `030` 的跨源 `Link` 校验、`4 MiB` 限制、`*RateLimitError`（`429`/`403`）与单页无 `Link: rel="next"` 才返回非空 `singlePageETag` 规则；
  - **跨页去重与排序**：因 `sort=updated&direction=desc` 翻页期间活跃 PR 可能跨页重复出现，按 `pr.Number` 去重（保留 `UpdatedAt` 较新项，相等保留先见项），随后按 `Number` 升序排列；每条 PR 的 `Labels` 去重并 `slices.Sort` 归一化为非 `nil` 切片。
- `GetPullRequest(ctx, owner, repo string, prNumber int64) (PullRequest, int, error)`：校验 `prNumber > 0`，发 `GET /repos/{owner}/{repo}/pulls/{pull_number}`。

### 3.2 `providers/github/pr_state.go`

- 配置 JSON：`{ "repo": "owner/name", "token_ref": "...", "base_url": "..." }`（校验 `ValidateRepo` 与 `deps.Secrets != nil`，`deps.Now == nil` 回退 `time.Now`）；
- **幂等有界 FIFO 游标**（容量 `4096`）：
  ```go
  type prWatermark struct {
      Sig string `json:"sig"` // "<normState>|<headSHA>|<draft>|<labelsDigest>|<updatedUTC>"
      Rev uint64 `json:"rev"`
  }
  type prStateCursor struct {
      Seen  map[string]prWatermark `json:"seen"`  // key: strconv.FormatInt(pr.Number, 10)
      Order []string               `json:"order"`
      ETag  string                 `json:"etag,omitempty"`
  }
  ```
  - 游标 JSON 畸形立即报错（绝不静默清空）；反序列化后初始化 `nil` `Seen` 并按 `Seen` 去重规范化 `Order`；更新已存在 key 时仅原地覆写 `cur.Seen[key]`，绝不向 `cur.Order` 追加重复项。
- **`304 Not Modified` 快路径**：当 `notModified == true` 时，返回空事件 `[]protocol.EventEnvelope{}`，**完整保留既有 `cur.ETag`、`cur.Seen` 与 `cur.Order`**（仅当 `304` 响应显式返回非空 `singlePageETag` 时更新 `cur.ETag`）；
- **状态归一化与单调 `revision`**：
  - `normState`：`pr.Merged == true` → `"merged"`，否则 `strings.ToLower(pr.State)`；
  - `labelsDigest`：排序后 `pr.Labels` 规范 JSON 的 SHA-256 前 16 位十六进制；
  - `sig := fmt.Sprintf("%s|%s|%t|%s|%s", normState, pr.HeadSHA, pr.Draft, labelsDigest, pr.UpdatedAt.UTC().Format(time.RFC3339Nano))`；
  - `prev, ok := cur.Seen[key]` 且 `prev.Sig == sig` 时跳过；否则 `tsRev := uint64(max(int64(1), pr.UpdatedAt.UTC().UnixMicro()))`，若 `ok && tsRev <= prev.Rev` 则 `rev = prev.Rev + 1`，否则 `rev = tsRev`；
  - 取局部拷贝 `occ := pr.UpdatedAt.UTC()` 赋给 `OccurredAt: &occ`，构造合法 `protocol.EventEnvelope`（`Payload` 含全部 11 字段：`pr_number`, `state`, `head_sha`, `head_ref`, `base_ref`, `draft`, `merged`, `labels`, `author`, `revision`, `updated_at`）；
  - 非 `304` 时：单页完结保存 `cur.ETag = singlePageETag`，多页/截断清空 `cur.ETag = ""`；遇 `*RateLimitError` 返回 `PollResult{RetryAfter: rl.RetryAfter}, rl` 不推进游标。

### 3.3 `providers/github/provider.go` 扩展

- 在 `Schemas()` 中新增 `github_pr_state`（`KindSignal`、`Provider: "github"`、`Execution: spi.ExecutionPureNetworkIO`，属性 `repo` 必填、`base_url` 可选、`token_ref` `SecretRef: true`，`Outputs` 完整声明 `pr_number`/`state`/`head_sha`/`head_ref`/`base_ref`/`draft`/`merged`/`labels`/`author`/`revision`/`updated_at`）；在 `NewPoller` 中路由 `"github_pr_state"`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`providers/github/pr_state_test.go`（全部基于 `httptest.NewServer` + `deps.HTTPClient`，含 `TestGitHubPRState_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（状态跃迁、标签顺序无关、跨页去重与同微秒单调 `revision`）**：
   - 同 PR 两次返回不同顺序标签 `["b", "a"]` vs `["a", "b"]` → 归一化为 `["a", "b"]`、第 2 次零重复事件；同微秒追加标签 → `rev = prev.Rev + 1`；`merged_at != nil` 归一化为 `"merged"`；翻页期间跨页重复 PR 保留较新 `UpdatedAt` 仅发 1 条事件。
2. **Probe 2（跨 PR 隔离与幂等 FIFO 游标淘汰）**：
   - 容量 `2` 时对 PR `#1` 连续跃迁 2 次再观察 PR `#2` → 断言 `#1` 与 `#2` 均保留，仅在 `#3` 到来时淘汰 `#1`；畸形游标 JSON 返回错误不静默重置。
3. **Probe 3（单页 `ETag`/`304` 持久保留、多页清 `ETag` 与 `429 Retry-After`）**：
   - 单页返回保留 `ETag` → 第 2 轮返回 `304 Not Modified` 产出 0 事件 → **第 3 轮断言仍携带相同 `If-None-Match` 头**；多页截断清空 `ETag`；`429` + `Retry-After: 5` 透传 `RetryAfter == 5s` 不推进游标。
4. **Probe 4（畸形 PR 字段 Fail-Closed、跨源 `Link`、OOM 与密钥零泄漏）**：
   - 缺失/零值 `updated_at`、空 `head_sha` 或 `number <= 0` 均 Fail-Closed 报错且不推进游标；跨源 `Link: rel="next"` 拒绝且零发 `Authorization`；超 `4 MiB` 报错；`401`/`500` 错误零明文令牌。
5. **Probe 5（真实 `gate/domain` `latest_by_revision` 联调 + 全局门禁收口）**：
   - 将 `github_pr_state` 产出的两条乱序事件（`rev1 < rev2`）以正/反序喂入 `016` `gatedomain.ApplyObservations`（`latest_by_revision`），断言两种顺序 100% 收敛至 `rev2` 且 `Conflict == false`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 SQLite/零 `nib` 与全单测 `< 30s` 全绿通过。
