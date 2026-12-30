# 分片 029：`pkg/plugin` 插件 SDK 底座（`SecretResolver`、双标记防自激回声与 `Provider` 注册表）

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.4 & §3.4 & §6.3、[../stage1/002-hookspurity-protocol-and-spi.md](../stage1/002-hookspurity-protocol-and-spi.md) 以及 [../stage2/010-lang-loader-and-golden-registry.md](../stage2/010-lang-loader-and-golden-registry.md)。
> **前置依赖**：Stage 1（`002` `internal/protocol`/`internal/spi`）、Stage 2（`010` `internal/lang` `BlockSchema`/`SchemaRegistry`）。
> **工作量预算**：`C=3, B=3, L=0 (0 LOC), S=4, G=0 => SWU=10`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片构建面向 `providers/github`（`030`）、`providers/sofa`（`031`）与后续第三方 `nerv-provider-*` 插件的轻量 SDK 底座 **`pkg/plugin`**（零 `internal/runtime/*`、零 `internal/store`、零 SQLite、零 `nib` 导入）：

1. **全通道零明文泄漏的密钥解析器（`secret.go`）**：定义值接收者脱敏包装类型 `SecretValue`（实现 `String`/`GoString`/`Format`/`MarshalJSON`/`MarshalText`/`LogValue`，拦截 `%s`/`%v`/`%+v`/`%#v`/`%x`/`%X`/JSON/Text/`slog` 全部通道），严格按段解析 `ParseSecretRef`，并提供检查 `ctx.Err()` 的 `EnvSecretResolver`、`FileSecretResolver`（拒绝空目录）与 `StaticSecretResolver`。
2. **多标记抗伪造与防 `--` 注入的双因子防自激回声（`echo.go`）**：严格落实 v2.3 §3.4 规则 5——禁止标记 ID 含 `"--"`（防 HTML5 注释提前截断），支持 `ExtractAllMarkers` 扫描正文全部合法标记对（防止 Bot 引用含伪造标记的外部评论时遗漏文末真实标记导致死循环！），`RecordOperation` 幂等去重防 FIFO 提前淘汰，`IsSelfEcho(senderID, body)` 强制联合校验可信 `senderID` 与已登记 `OperationID`。
3. **无全局状态的 `Provider` 装配接口与原子 `Registry`（`registry.go`）**：`ProviderDeps` 显式注入 `Secrets`、`Echo`、`HTTPClient` 与 `Now`（支持 `030`–`032` `httptest` 确定性测试），`RegisterSchemas` 先全量预检冲突再写入（冲突零脏写）。

- **绝对禁止事项**：
  - **严禁**在 `pkg/plugin` 中导入 `internal/runtime/*`、`internal/store`、`modernc.org/sqlite` 或任何 `nib` 包；
  - **严禁**使用包级全局 `var defaultRegistry`（必须显式构造 `NewRegistry()` 注入）；
  - **严禁**在 `IsSelfEcho` 中仅凭正文注释（不校验可信 `senderID`）或仅凭 `senderID`（不校验已登记 `OperationID`）返回 `true`。

---

## 2. 精确文件清单（共 4 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `pkg/plugin/secret.go` | `plugin` | `SecretValue`（全通道值接收者脱敏）、`ParseSecretRef`、`SecretResolver`、`EnvSecretResolver`、`FileSecretResolver`、`StaticSecretResolver` |
| Create | `pkg/plugin/echo.go` | `plugin` | `Marker`、`FormatMarkers`、`ExtractMarkers`、`ExtractAllMarkers`、`EchoGuardOptions`、`NewEchoGuard`（幂等有界 FIFO + 双因子 `IsSelfEcho`） |
| Create | `pkg/plugin/registry.go` | `plugin` | `PollResult`、`PollFunc`、`ActionHandler`、`ProviderDeps`、`Provider`、`Registry`（含全量预检原子 `RegisterSchemas`） |
| Create | `pkg/plugin/plugin_test.go` | `plugin_test` | 全通道脱敏/分段校验、多标记防伪造/幂等 FIFO、原子 `RegisterSchemas` 与 5 探针对抗矩阵 `TestPluginSDK_Adversarial` |

---

## 3. 保姆级实现细则

### 3.1 `pkg/plugin/secret.go`（全通道脱敏与严格分段解析）

- 哨兵错误：`ErrInvalidSecretRef`、`ErrSecretNotFound`；
- `SecretValue`：仅存私有字段 `raw string`，提供 `NewSecretValue(raw string) SecretValue` 与 `Value() string`；**所有格式化/序列化方法均强制使用值接收者**（保障非指针结构体字段 `fmt.Sprintf("%+v", s)` 不泄漏！）：
  - `String() string`、`GoString() string` → `"[REDACTED]"`；
  - `Format(f fmt.State, verb rune)` → 恒向 `f` 写入 `"[REDACTED]"`（彻底封死 `%x`/`%X`/`%q` 字节转储！）；
  - `MarshalJSON() ([]byte, error)` → `[]byte("\"[REDACTED]\"")`；
  - `MarshalText() ([]byte, error)` → `[]byte("[REDACTED]")`；
  - `LogValue() slog.Value` → `slog.StringValue("[REDACTED]")`。
- `ParseSecretRef(ref string) (name string, err error)`：
  - 去除首尾空白后按 `"."` 切分段，**仅接受三种精确形态**：
    - 1 段：`<name>`；
    - 2 段：`secret.<name>`；
    - 3 段：`secret.<name>.ref`；
  - 拒绝 `"foo.ref"`、`"secret."`、`"secret..ref"`、`"secret.a.b.c"` 等任意其他形态；随后校验 `<name>` 严格匹配 `^[a-zA-Z0-9_-]{1,64}$`，违例返回 `ErrInvalidSecretRef`；
- `type SecretResolver interface { Resolve(ctx context.Context, ref string) (SecretValue, error) }`：所有实现入口均**首先检查 `if err := ctx.Err(); err != nil { return SecretValue{}, err }`**：
  - **`EnvSecretResolver`**（`NewEnvSecretResolver(prefix string)`，空前缀默认 `"NERV_SECRET_"`）：经 `ParseSecretRef` 提取 `<name>` → 转大写并将 `-` 换为 `_` 查 `os.LookupEnv(prefix + upperName)`；缺失或全空白返回 `ErrSecretNotFound`；
  - **`FileSecretResolver`**（`NewFileSecretResolver(dir string) (*FileSecretResolver, error)`）：拒绝空白 `dir`（防误读当前工作目录），经 `ParseSecretRef` 校验后读 `filepath.Join(dir, name)`（带 `//nolint:gosec // G304: name validated by ParseSecretRef`），剥离尾随 `\r\n`，缺失或空返回 `ErrSecretNotFound`；
  - **`StaticSecretResolver`**（`NewStaticSecretResolver(m map[string]string) (*StaticSecretResolver, error)`）：构造时经 `ParseSecretRef` 规范化并深拷贝每个键（非法键报错），`Resolve` 同样校验 `ParseSecretRef` 防测试绕过。

### 3.2 `pkg/plugin/echo.go`（多标记防伪造与幂等有界 FIFO）

- `type Marker struct { OriginID string; OperationID string }`；
- 统一 ID 校验辅助 `validateMarkerID(id string) error`：匹配 `^[a-zA-Z0-9:._-]{1,128}$` **且禁止 `strings.Contains(id, "--")`**（防 HTML5 注释提前截断/注入）；`FormatMarkers`、`NewEchoGuard`（当 `OriginID != ""`）与 `RecordOperation` 共用此校验；
- `FormatMarkers(originID, operationID string) (string, error)` → `<!-- nerv:origin=<originID> nerv:op=<operationID> -->`；
- `ExtractAllMarkers(body string) []Marker`：扫描 `body` 中全部合法标记对按出现顺序返回非 `nil` 切片；`ExtractMarkers(body string) (originID, operationID string, ok bool)` 返回首个合法标记对（无则 `false`）；
- `EchoGuard`（`sync.Mutex` 线程安全）：
  - `NewEchoGuard(opts EchoGuardOptions) (*EchoGuard, error)`：`MaxTrackedOps == 0` 默认 `8192`，拒绝 `< 0`；`OriginID != ""` 须通过 `validateMarkerID`；去重归一化 `TrustedSenderIDs`（忽略空白项）；
  - **`RecordOperation(operationID string) error`（严格幂等）**：通过 `validateMarkerID` 校验；**若 `operationID` 已在 tracked set 中直接返回 `nil`（绝不向 FIFO 队列追加重复项导致容量缩水与提前淘汰！）**；否则入队，超 `MaxTrackedOps` 时淘汰队头；
  - **`IsSelfEcho(senderID, body string) bool`**：
    1. `senderID` 必须非空且命中 `TrustedSenderIDs`（非可信发送方一律返回 `false`）；
    2. 调用 `ExtractAllMarkers(body)`，**只要任一合法标记对**满足 `opID` 在已登记集合中且（`g.originID == "" || m.OriginID == g.originID`），返回 `true`；否则返回 `false`。

### 3.3 `pkg/plugin/registry.go`（零全局态 `Provider` 与原子 `Registry`）

- 哨兵错误：`ErrProviderAlreadyRegistered`、`ErrProviderNotFound`；
- 插件接口（零 `internal/runtime/local` 依赖）：
  ```go
  type PollResult struct {
      Events     []protocol.EventEnvelope
      NextCursor string
      RetryAfter time.Duration
  }

  type PollFunc func(ctx context.Context, cursor string) (PollResult, error)

  type ActionHandler interface {
      Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error)
      Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error)
  }

  type ProviderDeps struct {
      Secrets    SecretResolver
      Echo       *EchoGuard
      HTTPClient *http.Client     // 可选；nil 时 Provider 回退至带合理超时的默认客户端；测试注入 httptest.Server.Client()
      Now        func() time.Time // 可选；nil 时回退至 time.Now
  }

  type Provider interface {
      Name() string
      Schemas() []lang.BlockSchema
      NewPoller(spec spi.CollectorSpec, deps ProviderDeps) (PollFunc, error)
      NewActionHandler(actionType string, cfgJSON []byte, deps ProviderDeps) (ActionHandler, error)
  }
  ```
  *(目标 `BaseURL`/端点覆写经 `spec.ConfigJSON` / `cfgJSON` 传入，传输/TLS/桩化经 `deps.HTTPClient` 注入。)*
- `Registry`：
  - `NewRegistry() *Registry`
  - `Register(p Provider) error`：拒绝 `p == nil`、`p.Name() == ""` 或 `p.Name() != strings.TrimSpace(p.Name())`；遍历 `p.Schemas()` 校验每项 `s.Validate() == nil`、`s.Provider == p.Name()` 且 `p.Schemas()` 内部无重复 `(s.Kind, s.TypeName)`；重复 Provider 名返回 `ErrProviderAlreadyRegistered`；
  - `Get(name string) (Provider, bool)`、`Names() []string`（字典序非 `nil` 切片）；
  - `RegisterSchemas(reg *lang.SchemaRegistry) error`：拒绝 `reg == nil`；**先全量预检**全部待注册 `(s.Kind, s.TypeName)` 均未在 `reg`（经 `reg.Lookup`）或已注册 Provider 间冲突，确认零冲突后再按 `Names()` 字典序写入 `reg`（冲突时 `reg` 零部分写入！）。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

`pkg/plugin/plugin_test.go`（含核心单测与 `TestPluginSDK_Adversarial`，顶部映射 Probe 1–5，确保所有导出方法均被调用满足 `deadcode -test`）：

1. **Probe 1（全通道脱敏与多标记双因子防回声）**：
   - 验证 `SecretValue` 经 `%s`/`%v`/`%#v`/`%x`/`%X`、嵌入非指针结构体 `fmt.Sprintf("%+v", wrap)`、`json.Marshal`、`MarshalText` 与 `slog.NewJSONHandler` 输出中**绝对不含明文**，恒为 `"[REDACTED]"`；
   - 验证 `EchoGuard.IsSelfEcho`：可信 Bot + 伪造标记在前 + 真实已登记标记在后 → **`true`**（防引用死循环！）；不可信用户携带双标记含真实已登记 `OperationID` → **`false`**；可信 Bot 无已登记标记或错误 `OriginID` → **`false`**。
2. **Probe 2（严格分段解析、防 `--` 注入与幂等 FIFO）**：
   - `ParseSecretRef` 拦截 `"foo.ref"`、`"secret."`、`"secret..ref"`、`"secret.a.b.c"`、`"../etc/passwd"`；`NewFileSecretResolver("")` 报错；`FormatMarkers`/`NewEchoGuard`/`RecordOperation` 拦截含 `"--"` 或空白 ID；
   - `MaxTrackedOps = 2` 时调用 `RecordOperation("op-1")` 两次再 `RecordOperation("op-2")` → 断言 `"op-1"` 与 `"op-2"` **均保留**，直到 `"op-3"` 到来才淘汰 `"op-1"`。
3. **Probe 3（`SecretResolver` 取消上下文与 `Registry` 校验）**：
   - 三类 `SecretResolver` 对已取消 `ctx` 均返回 `ctx.Err()`；`"secret.github-pat.ref"` 映射 `NERV_SECRET_GITHUB_PAT`；`FileSecretResolver` 剥离 `\r\n` 且空文件返回 `ErrSecretNotFound`；
   - `Registry.Register` 拒绝带前后空格的名称、跨 Provider 越权 Schema 或内部重复 `(Kind, TypeName)`。
4. **Probe 4（`RegisterSchemas` 冲突零污染、深拷贝与并发 `-race`）**：
   - 预置冲突 Schema 到 `lang.SchemaRegistry` 后调用 `RegisterSchemas` → 返回错误且断言先前 Provider 的 Schema **未被部分写入**；
   - 修改传入 `NewStaticSecretResolver` 的原 map 不影响结果；并发 `RecordOperation` + `IsSelfEcho` 在 `-race` 下零竞态。
5. **Probe 5（依赖边界与全局门禁收口）**：
   - 断言 `pkg/plugin` 非测试源码零导入 `internal/runtime/`、`internal/store`、`modernc.org/sqlite`、`nib`；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认全部通过 `< 30s`。
