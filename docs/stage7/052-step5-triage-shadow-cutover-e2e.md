# 分片 052：`cmd/nerv` 接入 `typesafe`/`JudgePool`/`Shadow` 与 Step 5 里程碑全链路 E2E 验收

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §5.1 & §6.2、[../stage4/032-cli-watch-and-dev-server.md](../stage4/032-cli-watch-and-dev-server.md) 以及 [047](./047-judge-answer-protocol-and-constitution-egress.md)–[051](./051-cutover-hot-update-and-cli-watch-update.md)。
> **前置依赖**：Stage 6（`038`–`046`）、Stage 7（`047`–`051` 全部前置切片）。
> **工作量预算**：`C=3, B=4, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片将 Stage 7 的全部组件（`providers/typesafe`、`judgepool.Pool`、`shadow.Recorder`、`Constitution` 出境策略）最终装配进全仓唯一二进制 **`cmd/nerv`**，并以真实 SQLite + `httptest.NewServer` 假 GitHub + 假 `typesafe` 跑通七步路线图 **Step 5 里程碑端到端闭环验收（零 `nib`、零 CGo、零真实公网请求、零 TLA+ 漂移）**：

1. **默认 Provider 注册扩展（`internal/cli/root.go`）**：
   - 在 `DefaultProviderRegistry()` 中注册 `typesafe.NewProvider()`（与 `github`/`sofa` 共存于 `buildSchemaRegistry` 零冲突）。
2. **`nerv server` 完整 Speed 1 与影子控制面装配（`internal/cli/server.go`）**：
   - 创建 `judgepool.Pool`（默认 `MaxConcurrency: 8`、`DefaultTimeout: 30s`、`CacheSize: 1024`）与 `shadow.Recorder`（基于当前数据库无关 `store.Store`）；
   - 扩展 `planAwareUnitLoader`：在 `LoadUnit` 与 `CutoverUnit` 加载含 `plan.Judges` 的单元时，合并 `plan.Providers` 与 `plan.Judges` 配置并经 `typesafe.NewEvaluator(cfgJSON, deps)` 构造缓存 `engine.JudgeBinding`（含 `Evaluator`/`EndpointTrust`/`EndpointHost`），通过 `ResolveJudge` 注入 `EngineConfig.JudgeResolver`；
   - 将 `JudgePool`、`EgressPolicy`、`ShadowRecorder` 接入 `EngineConfig`，将 `Shadow: shadowRec` 接入 `server.ServerConfig`；优雅停机按序排空 `srv.Shutdown` → `wsHub.Close` → `eng.Stop` → `judgePool.Close` → `collectors.Close` → `st.Close()`。
3. **Step 5 里程碑全链路 E2E 验收（`internal/cli/step5_e2e_test.go`）**：
   - 端到端覆盖：野生 GitHub Issue 低置信度安全刹车 vs 高置信度直通、并行多 `Noul`、`VaultFence` 出境阻断与凭据脱敏、`shadow` 双跑零副作用与权限裁剪 REST、`cutover` 生产热更新 + SQLite 冷重启不丢状态与优雅停机。

- **绝对禁止事项**：
  - **严禁**在 `cmd/` 下新增除 `cmd/nerv` 外的第二个二进制；
  - **严禁**在单测中发起真实公网 HTTP 请求或依赖真实外部大模型 API Key；
  - **严禁**引入任何 `nib` 依赖或修改 `contracts/actors/`。

---

## 2. 精确文件清单（共 3 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `internal/cli/root.go` | `cli` | `DefaultProviderRegistry()` 注册 `typesafe.NewProvider()` |
| Modify | `internal/cli/server.go` | `cli` | 装配 `judgepool.Pool`/`shadow.Recorder`/`EgressPolicy`、`planAwareUnitLoader.ResolveJudge`、`ServerConfig.Shadow` 与优雅关闭 |
| Create | `internal/cli/step5_e2e_test.go` | `cli_test` | Step 5 里程碑全链路端到端验收（假 GitHub + 假 `typesafe` + SQLite 冷重启）与 5 探针对抗矩阵 `TestStep5CLI_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `internal/cli/root.go` 与 `internal/cli/server.go`

- `DefaultProviderRegistry()`：依次注册 `github.NewProvider()`、`sofa.NewProvider()` 与 `typesafe.NewProvider()`；
- `planAwareUnitLoader` 增量支持按 `(UnitID, JudgeAddr)` 隔离的 `JudgeResolver`（彻底杜绝多单元或多别名 `provider.typesafe.<alias>` 互踩！）：
  - 维护受 `sync.RWMutex` 保护的 `judges map[judgeBindingKey]engine.JudgeBinding`（`judgeBindingKey{UnitID, JudgeAddr}`，与 `pluginActionBridge` 同构）；
  - 在 `LoadUnit` 与 `CutoverUnit` 中先按本 `unitID` 构造新映射，校验全部通过后再原子替换该 `unitID` 下的全部条目（`UnloadUnit` 同步清理该 `unitID` 条目）：
    1. 遍历 `plan.Judges`，经 `normalizeProviderName(j.Provider, j.TypeName) == "typesafe"` 识别 `typesafe` 裁判块（严禁直接写 `j.Provider == "typesafe"`，因 `PlanExternalNode.Provider` 恒为 `"provider.<name>"` 或 `"provider.<name>.<alias>"`！）；
    2. 优先按精确 `p.Address == j.Provider` 匹配 `PlanProvider`（保留 `provider.typesafe.prod` vs `provider.typesafe.candidate` 等多别名隔离），未命中别名时再回退无别名 `p.Name == "typesafe"`；
    3. 合并 `p.Attributes`（`base_url`/`token_ref`/`endpoint_trust`）+ `p.Model`（非空时写入 `"model"`）+ `j.Model` 覆写构造规范 `cfgJSON`，调用 `typesafe.NewEvaluator(cfgJSON, deps)` 生成 `engine.JudgeBinding`（任一失败立即返回错误，阻断无效单元加载！）；
- `nerv server` 启动与停机：
  - 注入 `EngineConfig.{JudgePool, JudgeResolver, EgressPolicy, ShadowRecorder}` 与 `ServerConfig.Shadow`；
  - 收到 `ctx.Done()` 时在 `10s` `shutdownCtx` 内严格按序关闭：`srv.Shutdown` → `wsHub.Close` → `eng.Stop` → `judgePool.Close` → `collectors.Close` → `st.Close()`，零 goroutine 泄漏。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`internal/cli/step5_e2e_test.go`（含 Step 5 里程碑端到端验收与 `TestStep5CLI_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（野生 GitHub Issue 语义分诊：低置信度安全刹车 vs 高置信度直通）**：
   - 启动 `httptest.NewServer` 假 GitHub 与假 `typesafe`；启动 `nerv server --dev --listen 127.0.0.1:0`（SQLite 文件库，注入 `opts.HTTPClient` & `opts.Secrets`）；
   - 投递 Issue #1（假 `typesafe_choice` 返回 `bug_report: 0.48` `< 0.70`）→ 断言 `match_answer` 精准命中 `needs_human` 安全刹车，仅打 `needs-triage` 标签，高置信度分支调用数为 `0`；
   - 投递 Issue #2（假 `typesafe_choice` 返回 `bug_report: 0.91` `>= 0.70`）→ 断言高置信度路由 `reflex` 精准执行 `1` 次，不打 `needs-triage` 标签。
2. **Probe 2（并行多 `Noul` 评估 + `VaultFence` 出境阻断与凭据脱敏）**：
   - 投递含并行 `questions` 的 `typesafe_noul` 规则验证两项独立概率同时评估；
   - 在 `/personal/vault`（`VaultFence: true`）下投放配置 `endpoint_trust = "external_cloud"` 的 `judge` 规则 → 断言被 `Constitution` 拦截、假 `typesafe` 收到请求数为 **`0`**；
   - 在 `/ops/ci`（`public`）下投递正文含 `ghp_secret1234567890abcdef` 的事件 → 断言假 `typesafe` 收到的 `text` 中该 token 已被脱敏为 `[REDACTED]`。
3. **Probe 3（`shadow` 影子双跑零副作用与 `/api/v1/shadow/*` 权限裁剪）**：
   - 同一神经配置主 `typesafe_choice` 与 `shadow = true` 候选模型（假服务对影子返回相反高置信度分类）：
     - 断言外部 `reflex` **严格仅按主模型执行 1 次（影子零副作用！）**；
     - `GET /api/v1/shadow/summary` 与 `GET /api/v1/shadow/diffs` 精确返回 `TotalCompared >= 1`、`DisagreedCount >= 1`；
     - 携带 `X-Nerv-Act-As-Type: agent` 视角访问私有目录影子对账接口返回与不存在单元字节级一致的 `404`。
4. **Probe 4（`cutover` 生产热更新 + SQLite 冷重启不丢状态）**：
   - 运行中经 `PUT /api/v1/units/{id}/source`（或离线 `nerv watch update`）执行 `cutover` 热更新（删除旧 `timeout`、重命名 `gate`），验证零幽灵超时、`cooldown` 冷却期保持有效、下一轮轮询自动填满新版 `gate`；
   - 取消 `ctx` 停机后以同一 `--state-dir` 重启 `nerv server --dev`，验证 `ShadowSummary` 与 `cooldown` 完整恢复且零重复外部动作。
5. **Probe 5（单二进制红线、优雅停机与 Stage 7 全量门禁收口）**：
   - 验证 `cmd/` 仍仅有 `cmd/nerv` 唯一入口；取消 `ctx` 于 `< 2s` 内优雅退出返回 `0`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、零 `nib`、三大 TLA+ 模型 **0s 缓存跳过** 与全部单测 `< 30s` 全绿通过（**Step 5 里程碑圆满达成！**）。
