# 分片 008：`internal/tlcrunner` 容器/JVM 运行器、`tools/tla2tools` 与 `proofs.lock.json` 0s 缓存

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 VI & VII，以及 [001a-quality-gate-libraries.md](./001a-quality-gate-libraries.md) §3.3（`tools/formallock` 锁校验函数白名单）。
> **前置依赖**：分片 `001a`、`001b`（完成后须通过 `go run ./scripts/check-go-quality.go --full` 验收）。
> **工作量预算**：`C=4, B=2, L=0 (0 LOC), S=4, G=2 => SWU=12`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片在 `009`（`gen_tla.go`）落地之前，先把 **官方 `tla2tools.jar` 拉取校验、跨平台 `tlc2.TLC` 执行器，以及 LF 归一化 SHA-256 `proofs.lock.json` 0s 增量跳过缓存** 用最小静态 `.tla`/`.cfg` 夹具完全跑通：

1. **`tools/tla2tools` + `scripts/fetch-tla2tools.go`**：100% 纯 Go 标准库（零第三方依赖），幂等下载并强制校验官方 TLA+ v1.7.1 `tla2tools.jar` 的 SHA-256（导出 `EnsureWithChecksum` 供 `httptest.NewServer` 离线单测，`Ensure` 委托调用并强校验 `PinnedSHA256`）。
2. **`internal/tlcrunner`**：
   - LF 归一化 SHA-256 指纹计算（覆盖 `.tla` + `.cfg` + `tla2tools.PinnedSHA256` + `CheckDeadlock`，消除 Windows CRLF 与 Linux LF 差异导致的缓存抖动）；
   - `proofs.lock.json` 读写、并发安全更新与匹配（`LoadProofLock`、`SaveProofLock`、`CheckProofLock`、`VerifyCached`，函数名与 `001a` `tools/formallock` 白名单 100% 对齐）；
   - 跨平台 `tlc2.TLC` 执行器（支持可注入 `LookPath` 优先探测本机 `java`，无本机 Java 时回退容器 `podman`/`docker` `eclipse-temurin:21-jre-alpine` 并使用容器内可写 `-metadir /tmp/tlc-meta` 与 POSIX 路径，默认 `NERV_TLC_MAX_HEAP=1536m`、`NERV_TLC_WORKERS=2` 防 OOM）。
3. **静态 `.tla`/`.cfg` 正反夹具验证**：在 `//go:build formal` 下验证正例冷跑 + 二次 0s 缓存命中，以及负控夹具被真实 TLC 精准拦下。

- **绝对禁止事项**：
  - **严禁**把 `tools/tla/tla2tools.jar` 提交到 Git（必须在 `.gitignore` 中忽略）；
  - **严禁**在常规 `go test ./...`（无 `-tags=formal`）中启动真实 JVM/容器 TLC（常规单测全部用纯函数 + `httptest.NewServer` + 假执行器保持 `< 2s`）；
  - **严禁**默认开启 `Force = true` 绕过 `proofs.lock.json`；
  - **严禁**引入任何第三方 Go 依赖或创建顶层 `cmd/`。

---

## 2. 精确文件清单（共 8 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `tools/tla2tools/fetch.go` | `tla2tools` | `PinnedURL`、`PinnedSHA256`、`ResolveJarPath`、`VerifyFileSHA256`、`EnsureWithChecksum`、`Ensure` |
| Create | `tools/tla2tools/fetch_test.go` | `tla2tools_test` | 基于 `httptest.NewServer` 验证下载、幂等跳过、SHA-256 篡改拒绝、`TLA2TOOLS_JAR` 预装只读路径与对抗测试 |
| Create | `scripts/fetch-tla2tools.go` | `main` (`//go:build ignore`) | 极薄（`< 30` LOC）一键拉取/校验 `tools/tla/tla2tools.jar` 包装脚本 |
| Create | `internal/tlcrunner/lock.go` | `tlcrunner` | `ProofLock`、`ProofLockEntry`、`ComputeFingerprint`（LF 归一化）、`LoadProofLock`、`SaveProofLock`、`CheckProofLock` |
| Create | `internal/tlcrunner/runner.go` | `tlcrunner` | `RunOptions`、`VerifyResult`、`CommandExec`、`Run`（本地 `java`/容器回退）、`VerifyCached`（每锁路径并发安全写）与 TLC 输出解析 |
| Create | `internal/tlcrunner/runner_test.go` | `tlcrunner_test` | Tier 1 零 JVM 单测：CRLF/LF 指纹、并发 `UpdateLock`、`Force` 保兄弟项、容器 argv、千分位状态解析与 5 探针对抗矩阵 |
| Create | `internal/tlcrunner/formal_test.go` | `tlcrunner_test` | `//go:build formal` 真实 TLC 正例（冷跑 + 二次 0s 缓存跳过）与 `TestTLCRunner_NegativeControl_InvariantViolation` |
| Modify | `.gitignore` | — | 追加 `tools/tla/tla2tools.jar` |

---

## 3. 保姆级实现细则

### 3.1 `tools/tla2tools/fetch.go`

- 锁定常量：
  - `PinnedURL = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.1/tla2tools.jar"`
  - `PinnedSHA256 = "d532ba31aafe17afba1130f92410d9257454ff7393d1eb2fe032f0c07f352da5"`
  - `URLEnvVar = "NERV_TLA2TOOLS_URL"`、`PathEnvVar = "TLA2TOOLS_JAR"`
- `ResolveJarPath(defaultPath string) string`：若 `TLA2TOOLS_JAR` 非空直接返回其路径，否则返回 `defaultPath`。
- `VerifyFileSHA256(path, expectedHex string) error`：流式计算文件 SHA-256（不可避免的 `os.Open` 加具体 `//nolint:gosec // G304: ...` 满足 `gosec` + `nolintlint`），大小写不敏感比对。
- `EnsureWithChecksum(ctx context.Context, jarPath, downloadURL, expectedSHA256 string, logW io.Writer) error`：
  1. 若 `jarPath` 已存在且 `VerifyFileSHA256(jarPath, expectedSHA256) == nil`，直接返回 `nil`（0s 幂等复用）；
  2. 若 `TLA2TOOLS_JAR` 非空且与 `jarPath` 相同但文件缺失或校验失败，直接报错不尝试覆写只读预装路径；
  3. 调用 `os.MkdirAll(filepath.Dir(jarPath), 0o755)` 确保父目录存在，通过带 `2m` 超时的 `http.NewRequestWithContext` 下载（非 `200 OK` 报错，正确关闭 `resp.Body` 满足 `bodyclose`），流式写入同目录 `os.CreateTemp` 临时文件并同步算 SHA-256；校验不匹配立即删除临时文件并报错；校验通过后 `Close()` 并按 Windows 安全方式（`runtime.GOOS == "windows"` 且目标已存在时先 `os.Remove`）重命名到 `jarPath`。
- `Ensure(ctx context.Context, jarPath string, logW io.Writer) error`：解析 `NERV_TLA2TOOLS_URL`（空则 `PinnedURL`）并委托 `EnsureWithChecksum(ctx, jarPath, url, PinnedSHA256, logW)`。

### 3.2 `internal/tlcrunner/lock.go`

- `ProofLock`（遵循 `tmgocheck` `dtoomitempty`：map 字段 `Models` 不加 `omitempty`）：
  ```go
  type ProofLock struct {
      Version int                       `json:"version"` // 固定 1
      Models  map[string]ProofLockEntry `json:"models"`
  }

  type ProofLockEntry struct {
      Fingerprint    string `json:"fingerprint"` // "sha256:<64-hex>"
      DistinctStates int64  `json:"distinct_states"`
      VerifiedAt     string `json:"verified_at"` // RFC3339 UTC
  }
  ```
- `ComputeFingerprint(tlaBytes, cfgBytes []byte, toolchainID string, checkDeadlock bool) string`：将 `\r\n` 归一化为 `\n`，以长度前缀分隔 `toolchainID`、`checkDeadlock`、`tlaLF`、`cfgLF` 计算 SHA-256，返回 `"sha256:" + hex`。
- `LoadProofLock(path string) (*ProofLock, error)`：文件不存在返回空 `&ProofLock{Version: 1, Models: map[string]ProofLockEntry{}}` 与 `nil`；JSON 损坏或 `Version != 1` 返回明确错误。
- `SaveProofLock(path string, lock *ProofLock) error`：先 `os.MkdirAll(filepath.Dir(path), 0o755)`，再 `json.MarshalIndent`（带尾部 `\n`）并经 Windows 安全临时文件原子落盘。
- `CheckProofLock(lock *ProofLock, modelName, fingerprint string) bool`：`lock != nil && entry, ok := lock.Models[modelName]; ok && entry.Fingerprint == fingerprint && fingerprint != ""`。

### 3.3 `internal/tlcrunner/runner.go`

- `RunOptions`：
  - `ModelName string`、`TLAPath string`、`CFGPath string`、`JarPath string`（空时默认 `tla2tools.ResolveJarPath("tools/tla/tla2tools.jar")`）、`LockPath string`；
  - `MaxHeap string`（空读 `NERV_TLC_MAX_HEAP`，默认 `"1536m"`）、`Workers int`（`<=0` 读 `NERV_TLC_WORKERS`，默认 `2`）；
  - `CheckDeadlock bool`、`Force bool`、`UpdateLock bool`、`Timeout time.Duration`（`<=0` 默认 `5 * time.Minute`）；
  - `Exec CommandExec`（可选测试注入接口，空时走 `exec.CommandContext` + `//nolint:gosec // G204: ...`）、`LookPath func(string) (string, error)`（可选测试注入，空时默认 `exec.LookPath`）。
- `VerifyResult`：`ModelName string`、`Fingerprint string`、`Skipped bool`、`DistinctStates int64`、`Duration time.Duration`、`RawOutput string`。
- **`Run(ctx context.Context, opts RunOptions) (VerifyResult, error)`**：
  - 优先 `lookPath("java")`：运行 `java -XX:+UseParallelGC -Xmx<MaxHeap> -cp <JarPath> tlc2.TLC -workers <Workers> -metadir <tmpMetaDir> [-deadlock] -config <cfg> <tla>`（`defer os.RemoveAll(tmpMetaDir)`）；
  - 无本机 `java` 时依次探测 `podman` / `docker`：运行 `<runtime> run --rm -v <tlaDir>:/work:ro [-v <cfgDir>:/cfg:ro] -v <jarPath>:/tla/tla2tools.jar:ro eclipse-temurin:21-jre-alpine java -XX:+UseParallelGC -Xmx<MaxHeap> -cp /tla/tla2tools.jar tlc2.TLC -workers <Workers> -metadir /tmp/tlc-meta [-deadlock] -config /<cfgMount>/<cfgBase> /work/<tlaBase>`（所有容器内路径强制 POSIX `/` 风格）；均不可用返回明确错误；
  - 解析 TLC 输出：退出码为 `0` 且含 `"Model checking completed. No error has been found."` 才判通过；用正则 `([\d,]+)\s+distinct states found` 匹配后去掉逗号再 `strconv.ParseInt(..., 10, 64)` 提取 `DistinctStates`；失败区分 `Invariant violated` / `Temporal properties were violated` / `Deadlock reached` / 语法错误。
- **`VerifyCached(ctx context.Context, opts RunOptions) (VerifyResult, error)`**（直接命中 `001a` `tools/formallock` 锁校验白名单）：
  1. 读取 `TLAPath`/`CFGPath`，以 `tla2tools.PinnedSHA256` 为 `toolchainID` 计算 `fp := ComputeFingerprint(...)`；
  2. 若 `!opts.Force && opts.LockPath != ""`：加载 `LoadProofLock(opts.LockPath)`，命中 `CheckProofLock(lock, opts.ModelName, fp)` 立即 0s 返回 `VerifyResult{ModelName: opts.ModelName, Fingerprint: fp, Skipped: true}, nil`；
  3. 否则在无锁状态下调用 `Run(ctx, opts)`（允许并发验证多个模型）；
  4. 若成功且 `opts.UpdateLock && opts.LockPath != ""`：获取按规范绝对路径索引的**每文件 `sync.Mutex`**（绝不跨 `Run` 持锁），在锁内**重新 `LoadProofLock(opts.LockPath)`**（确保 `Force: true` 不会清空兄弟模型、并发更新零丢失更新），更新 `lock.Models[opts.ModelName]` 后 `SaveProofLock`！

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`tools/tla2tools/fetch_test.go`（含 `TestTLA2Tools_Adversarial`）**：
   - 基于 `httptest.NewServer` 测试 `EnsureWithChecksum`：验证自动建父目录 + 首次下载、二次 0 请求幂等复用、内容篡改删除临时文件并报错、HTTP 500 报错、`TLA2TOOLS_JAR` 预装只读文件校验失败时不覆写原文件。
2. **`internal/tlcrunner/runner_test.go`（Tier 1 零 JVM/容器，含 `TestTLCRunner_Adversarial`）**：
   - **CRLF vs LF 归一化（Probe 2 & 3）**：同一模型 `\r\n` 与 `\n` 指纹 100% 相同；改 1 字节或翻 `CheckDeadlock` 指纹必变；
   - **0s 缓存命中、`Force` 保兄弟项与并发 `UpdateLock`（Probe 1, 2 & 3）**：计数 `CommandExec` spy 验证命中时调用次数 `0`；`Force: true` + `UpdateLock: true` 验证不清空锁文件中其他兄弟模型；`TestVerifyCached_ConcurrentUpdateLock` 在 `-race` 下并发更新同一 `LockPath` 的两个不同模型，断言两条记录均完整持久化；
   - **容器回退 argv 校验**：注入假 `LookPath`（无 `java`、有 `podman`），断言生成的 argv 包含 `--rm`、`:ro`、`-metadir /tmp/tlc-meta` 与 POSIX `/work/...` 路径；
   - **损坏锁文件与千分位状态数解析（Probe 3 & 4）**：覆盖 `1,234,567 distinct states found`、`0 distinct states found`、不变量/活性/死锁失败解析，以及 `Run` 失败不污染已有锁文件；
   - 所有导出函数全覆盖（满足 `deadcode -test`）。
3. **`internal/tlcrunner/formal_test.go`（`//go:build formal`）**：
   - `TestTLCRunner_Formal_MinimalModel`：冷跑 15 行计数器模型写入 `proofs.lock.json`，二次调用 `VerifyCached` 断言 `Skipped == true` 且 `< 50ms`（通过 `tools/formallock.CheckRepo(".")`）；
   - `TestTLCRunner_NegativeControl_InvariantViolation`：故意破坏 `Inv` 的模型经 `Run` 断言捕获不变量违例（通过 `formallock` 负控豁免）。
4. **全局质检收口**：执行 `go vet ./scripts/fetch-tla2tools.go` 与 `go run ./scripts/check-go-quality.go --full`，全部通过且 `< 30s`。
