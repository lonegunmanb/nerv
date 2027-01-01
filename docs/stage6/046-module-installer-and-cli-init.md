# 分片 046：`internal/lang/modfetch` 远程 Git 模块拉取、锁文件校验与 `nerv init`

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../stage3/024-cli-nerv-validate-plan-replay.md](../stage3/024-cli-nerv-validate-plan-replay.md) 以及 [045-lang-module-static-expansion.md](./045-lang-module-static-expansion.md)。
> **前置依赖**：Stage 3（`024` `internal/cli`）、Stage 6（`045` `lang.ModuleResolver` + `ExpandModules`）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片补齐远程 Git `module` 来源的受控安装与离线摘要锁校验，交付 **`nerv init`** 子命令，同时严守**编译/运行 100% 离线确定性**（只有 `nerv init` 触网，其余 `validate`/`plan`/`replay`/`watch`/`server` 全部纯离线校验 `.nerv/modules.lock.json` 与 `.nerv/modules/` 缓存！）：

1. **安全 Git 来源解析与纯 Go 拉取器（`internal/lang/modfetch/source.go`、`fetcher.go`）**：
   - 解析 `git::https://<host>/<org>/<repo>.git[//<subdir>]?ref=<tag-or-sha>`：
     - **强制安全白名单**：仅允许 `git::https://` 且必须显式固定 `?ref=<non-empty>`（严禁 `file://`、`ext::`、`http://` 明文、`git://`、`-` 开头标志注入、以及含 `..` 的越界 `subdir`！）；
   - 引入 `github.com/hashicorp/go-getter/v2`（零 CGo、不直接在 `modfetch` 中手写 `os/exec`）实现窄接口 `RemoteFetcher`（`GoGetterFetcher`，显式白名单仅启用 `getter.GitGetter`，支持测试期注入进程内 `FakeFetcher` 零公网请求！），拉取到临时目录后**仅提取目标目录内常规 `*.nerv.hcl` 文件**（剥离 `.git/`、拒绝符号链接、严守单文件 `<= 256 KiB` / 单模块 `<= 1 MiB` / `<= 64` 文件上限），原子落盘至 `<cacheDir>/modules/<canonicalKey>/`。
2. **确定性锁文件与离线 `LockedModuleResolver`（`internal/lang/modfetch/lock.go`）**：
   - 读写 `<cacheDir>/modules.lock.json`（按 `raw_source` 字典序排列，记录 `canonical_key`、`repo_url`、`subdir`、`ref`、`commit_sha` 与对排序 `*.nerv.hcl` 计算的 LF 归一化 `content_sha256`）；
   - 实现 `lang.ModuleResolver` 的 `LockedModuleResolver`：本地 `./`/`../` 委托 `lang.LocalModuleResolver`；远程 `git::https://...` 纯离线读取 `modules.lock.json` + 重新计算缓存目录 `content_sha256`，缺失返回 `lang.ErrModuleNotInstalled`（提示执行 `nerv init`），篡改返回 `ErrModuleDigestMismatch` Fail-Closed！
3. **`nerv init` 与全命令离线解析挂载（`internal/cli/init.go`、`internal/cli/root.go`）**：
   - 在唯一二进制 `cmd/nerv` 下新增 `nerv init [dir]`（支持 `--state-dir`、`--upgrade`、`--json`），递归扫描根模块及已拉取子模块的嵌套 `module` 块（严守 `<= 4` 层深度与环检测，失败原子清理临时目录不污染旧锁文件）；
   - 在 `cli.Options` 增量暴露可选 `ModuleFetcher modfetch.RemoteFetcher`，并为 `validate`/`plan`/`watch add`/`server` 统一注入 `modfetch.NewLockedModuleResolver` 离线解析器。

- **绝对禁止事项**：
  - **严禁**在 `internal/lang/modfetch` 中直接调用 `os/exec` 执行外部命令（统一委托 `github.com/hashicorp/go-getter/v2` 的 `GitGetter` 白名单，严禁 `file://`/`ext::`/`http://`/`ssh://` 协议逃逸）；
  - **严禁**在 `nerv validate`/`plan`/`replay`/`watch`/`server` 期间发起任何网络拉取；
  - **严禁**在 `cmd/` 下新增第二个二进制或在单测中发起真实公网请求。

---

## 2. 精确文件清单（共 13 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Modify | `go.mod` | — | 新增依赖 `github.com/hashicorp/go-getter/v2` |
| Modify | `go.sum` | — | 同步更新依赖校验和 |
| Create | `internal/lang/modfetch/source.go` | `modfetch` | `GitSource`、`ParseGitSource`（严格 `git::https://` + 禁内嵌凭据 + 必填 `?ref=` + 防 `subdir` 穿越）与 `CanonicalKey` |
| Create | `internal/lang/modfetch/lock.go` | `modfetch` | `LockFile`/`LockEntry`、LF 归一化 `ComputeDirDigest` 与离线 `LockedModuleResolver`（含防缓存越界） |
| Create | `internal/lang/modfetch/fetcher.go` | `modfetch` | `RemoteFetcher` 接口、`GoGetterFetcher`（`hashicorp/go-getter/v2` 白名单 `GitGetter` 临时目录拉取与提取）与递归 `Installer`（Windows 安全原子替换） |
| Create | `internal/lang/modfetch/modfetch_test.go` | `modfetch_test` | 解析安全边界、篡改/越界检测、嵌套递归安装与 5 探针对抗矩阵 `TestModFetch_Adversarial` |
| Create | `internal/cli/init.go` | `cli` | `nerv init [dir]` 子命令（`--state-dir`/`--upgrade`/`--json`，退出码 `0`/`1`/`2`） |
| Modify | `internal/cli/root.go` | `cli` | 挂载 `init` 子命令、`Options.ModuleFetcher` 并导出共享 `buildValidateOptions(baseDir, stateDir, nib)` |
| Modify | `internal/cli/validate.go` | `cli` | 调用 `buildValidateOptions` 注入离线 `LockedModuleResolver`（可选 `--state-dir`，默认 `<dir>/.nerv`） |
| Modify | `internal/cli/plan.go` | `cli` | 调用 `buildValidateOptions` 注入离线 `LockedModuleResolver`（可选 `--state-dir`，默认 `<dir>/.nerv`） |
| Modify | `internal/cli/watch.go` | `cli` | 构造 `watch.ManagerOptions` 时注入离线 `LockedModuleResolver` |
| Modify | `internal/cli/server.go` | `cli` | 静态 `--config-dir` 编译与 `watch.ManagerOptions` 统一注入离线 `LockedModuleResolver` |
| Modify | `internal/runtime/watch/manager.go` | `watch` | `ManagerOptions` 增量添加可选 `ModuleResolver lang.ModuleResolver` 并透传至 `compileWatchBytes` |

---

## 3. 保姆级实现细则

### 3.1 `ParseGitSource` 与安全白名单（`internal/lang/modfetch/source.go`）

- 仅接受 `strings.HasPrefix(raw, "git::https://")`（其他协议如 `file://`、`ext::`、`http://`、`ssh://`、`git://` 一律返回 `ErrUnsupportedSource`）；
- 剥离 `git::` 后经 `net/url.Parse` 严格校验：**拒绝 `u.User != nil`（严禁 URL 内嵌明文凭据，对齐 `[NERV006]`！）**、`u.Host == ""`、`u.Fragment != ""` 以及非预期或重复的 query 参数（仅允许单个 `ref` 参数）；
- 解析 `repoURL`、可选 `//<subdir>`（按 `path.Clean` 规范化并拒绝空段、`..`、以 `/` 或 `\` 开头、Windows 盘符）与必填 query `ref`（非空且不以 `-` 开头，拒绝空白/控制字符）；
- `CanonicalKey = sha256Hex(normalizedRepoURL + "//" + cleanSubdir + "@" + ref)[:16]`（纯十六进制 16 字符，100% 路径安全）。

### 3.2 锁文件与离线 `LockedModuleResolver`（`internal/lang/modfetch/lock.go`）

- 哨兵错误：`ErrUnsupportedSource`、`ErrModuleDigestMismatch`、`ErrLockfileCorrupt`；
- `ComputeDirDigest(dir string) (string, []lang.SourceFile, error)`：仅读取 `dir` 顶层常规 `*.nerv.hcl`（显式拒绝符号链接、目录、单文件 `> 256 KiB`、总量 `> 1 MiB`、`> 64` 文件），按文件名排序并以 `\r\n -> \n` LF 归一化计算 SHA-256（确保 Windows/Linux 跨平台锁摘要完全一致！）；
- `LockedModuleResolver.Resolve(ctx, fromBaseDir, rawSource)`：
  1. 若 `strings.HasPrefix(rawSource, "./") || strings.HasPrefix(rawSource, "../")`：
     - **防缓存越界硬门禁**：先检查 `fromBaseDir` 是否位于 `<stateDir>/modules/` 内部——若远程缓存模块试图引用相对路径 `./` 或 `../`（如 `../../..` 逃逸读取 `rootDir` 或 `../<keyB>` 绕过邻模块摘要校验），**一律返回 `ErrUnsupportedSource` 拒绝**（远程模块仅允许通过固定 `git::https://...?ref=` 引用其他模块！）；
     - 仅当 `fromBaseDir` 属于本地根/本地子模块目录时，委托 `lang.LocalModuleResolver{AllowedRoot: rootDir}.Resolve`；
  2. 否则经 `ParseGitSource(rawSource)` 校验，查 `<stateDir>/modules.lock.json`：未命中或缓存目录不存在返回 `lang.ErrModuleNotInstalled`；命中后调用 `ComputeDirDigest(<stateDir>/modules/<key>)`，若 `digest != entry.ContentSHA256` 返回 **`ErrModuleDigestMismatch` Fail-Closed**！
  3. 仅在摘要完全匹配时返回 `lang.ResolvedModule{CanonicalKey: entry.CanonicalKey, DisplayRoot: ".nerv/modules/" + entry.CanonicalKey, BaseDir: cacheDir, Files: files}`。

### 3.3 `GoGetterFetcher`、`Installer` 与 `nerv init`（`fetcher.go`、`init.go`、`root.go`）

- 冻结拉取器接口：`type RemoteFetcher interface { Fetch(ctx context.Context, src GitSource, dstDir string) (commitSHA string, err error) }`；
- `GoGetterFetcher`（`github.com/hashicorp/go-getter/v2`，显式仅启用 `&getter.GitGetter{}`，禁止自动启用 `FileGetter`/`HttpGetter`/其他内置 getter，零 CGo、零直接 `os/exec`）：
  - 构造经 `ParseGitSource` 严格白名单校验后的 `git::https://<host>/<path>.git?ref=<ref>&depth=1`（若 `src.Ref` 为 40 位 hex SHA 则省略 `depth=1` 或交由 `GitGetter` 解析提交），经 `getter.Client{Getters: []getter.Getter{&getter.GitGetter{}}}` 拉取至独立隔离临时目录 `stageDir`（`defer os.RemoveAll(stageDir)`，确保目标缓存目录绝不落 `.git/`！）；
  - 从 `stageDir/.git`（如存在 `HEAD` / packed-refs）或拉取元数据提取 40 位小写 `commitSHA`（若 `src.Ref` 本身为 40 位 hex SHA 则校验一致；无法解析时返回显式错误或 `src.Ref` 的规范化 SHA）；
  - 仅从 `filepath.Join(stageDir, src.Subdir)` 顶层提取常规 `*.nerv.hcl` 至 `dstDir`（校验单文件 `<= 256 KiB` / 总计 `<= 1 MiB` / `<= 64` 文件，拒绝符号链接，目标目录不含 `.git/`），返回小写 40 字符 `commitSHA`；
- `Installer.Install(ctx, rootDir, stateDir string, upgrade bool) (LockFile, error)`：
  - 使用 `lang.LoadDirectory`（而非安装前必定失败的 `ValidateModule`！）从 `rootDir` 递归发现所有 `module` 块（跟踪 `depth <= 4` 与 `callStack` 防环，**同时穿透本地 `./`/`../` 子模块**，确保 `root -> ./local_a -> git::https://...` 一并安装！）；
  - 对每个远程 `GitSource`：若 `!upgrade` 且现有锁项 + 缓存目录摘要已完全匹配则跳过零网络请求（幂等快路径！）；否则调用 `RemoteFetcher.Fetch(ctx, src, tmpDir)` 到同盘临时目录，校验 `ComputeDirDigest` 后以 **Windows 安全原子替换** 落入 `<stateDir>/modules/<key>/`（存在旧目录时先改名备份 → 移入新目录 → 删备份，失败自动回滚恢复旧目录！）；
  - 全部成功后再原子写入 `<stateDir>/modules.lock.json`（任一步失败清理临时目录，绝不破坏既有可用锁文件！）；
- `nerv init [dir]`（`cobra.MaximumNArgs(1)`，默认 `"."`）：
  - 标志：`--state-dir`（默认 `<dir>/.nerv`）、`--upgrade`（bool，默认 `false`）、`--json`（bool，默认 `false`）；
  - 非法 `source` / 环 / 超 4 层 → 退出码 `2`；网络/I/O 错误 → 退出码 `1`；成功输出已锁定模块列表 JSON 或文本摘要返回 `0`；
- `internal/cli/root.go` 导出 `buildValidateOptions(baseDir, stateDir string, nib bool) lang.ValidateOptions`（注入 `modfetch.NewLockedModuleResolver(baseDir, stateDir)`），由 `validate.go`、`plan.go`、`watch.go`、`server.go` 及 `watch/manager.go` 统一调用。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD，零真实公网请求）

`internal/lang/modfetch/modfetch_test.go`（含 `TestModFetch_Adversarial`，顶部映射 Probe 1–5）：

1. **Probe 1（远程来源安全白名单、禁内嵌凭据与注入拦截）**：
   - `ParseGitSource` 合法解析 `git::https://github.com/org/repo.git//pr-guard?ref=v1.2.0` 与 40 位 hex SHA `?ref=a1b2...`；
   - 拒绝 `git::https://user:pass@github.com/org/repo.git?ref=v1`（内嵌凭据）、`git::https:///repo.git?ref=v1`（空 host）、`git::file:///etc/passwd?ref=main`、`git::ext::sh -c id?ref=main`、`git::http://plain.example/r.git?ref=v1`、缺失 `?ref=`、`?ref=--upload-pack=evil` 与 `//../../escape?ref=v1`！
2. **Probe 2（离线摘要锁校验、篡改 Fail-Closed 与防远程缓存越界）**：
   - 经 `FakeFetcher` 运行 `Installer.Install` 写入 `.nerv/modules/` 与 `.nerv/modules.lock.json` → `LockedModuleResolver` 离线解析 + `lang.CompileDir` 完整通过；
   - 篡改缓存中任意一个 `.nerv.hcl` 的 1 个字节 → 断言 `LockedModuleResolver` 返回 `ErrModuleDigestMismatch`、`lang.ValidateModule` 失败阻断；删除锁文件或缓存目录返回 `lang.ErrModuleNotInstalled`；
   - **防缓存越界**：远程缓存模块内声明 `source = "../../.."` 或 `source = "../<otherKey>"` → 断言 `LockedModuleResolver` 返回 `ErrUnsupportedSource` 拒绝！
3. **Probe 3（嵌套远程/本地穿透安装、幂等跳过、`--upgrade` 安全替换与失败回滚）**：
   - 根模块经本地子模块 `./local_a` 引用远程模块 `A`，`A` 内再嵌套引用远程模块 `B`：验证 `Installer.Install` 一次拉齐 `A` 和 `B` 并写入 2 条排序锁记录；二次不带 `--upgrade` 运行断言 `FakeFetcher` 调用数为 `0`；带 `--upgrade` 验证 Windows 安全替换；
   - 模拟拉取 `B` 失败 → 断言临时目录无残留且不损坏已有旧锁文件；超 4 层或循环引用报错。
4. **Probe 4（Windows/Linux LF 跨平台摘要一致与符号链接/超限拦截）**：
   - 同一模块文件分别以 CRLF 和 LF 写入，验证 `ComputeDirDigest` 输出完全一致的 SHA-256；
   - 缓存内含 `> 256 KiB` 文件或符号链接时被 `ComputeDirDigest` 拒绝。
5. **Probe 5（`nerv init` → 离线 `nerv validate` / `nerv plan` 闭环与全局质检收口）**：
   - 通过 `cli.Execute`（注入 `opts.ModuleFetcher = fakeFetcher`）执行 `nerv init <dir> --json` 返回 `0` → 随后移除 fetcher（纯离线！）执行 `nerv validate <dir>` 与 `nerv plan <dir>` 全部返回 `0`；
   - 断言 `internal/lang/modfetch` 零导入 `os/exec` 与 `nib`；执行 `go run ./scripts/check-go-quality.go --full`，确认零 CGo、零 `nib`、三大 TLA+ 0s 跳过与全单测 `< 30s` 全绿通过。
