# 分片 002：`tools/hookspurity` 纯度门禁、`internal/protocol` 因果信封与 `internal/spi` 零 `nib` 接口

> **上位规范**：执行本分片前必须完整通读 [README.md](./README.md)、[../architecture/nerv-v2.3.md](../architecture/nerv-v2.3.md) §2.5–§2.6 & §3.0，以及 [.specify/memory/constitution.md](../../.specify/memory/constitution.md)（v1.2.1）原则 II、III、V。
> **前置依赖**：分片 `001a`、`001b`（完成后须通过 `go run ./scripts/check-go-quality.go` 验收，且本片落地后 `check-go-quality.go` 会自动激活 `tools/hookspurity` 门禁）。
> **工作量预算**：`C=4, B=3, L=0 (0 LOC), S=4, G=0 => SWU=11`（上限 `<=12`；单文件行子能力 `<=2`；禁止 `*.go` 通配）

---

## 1. 目标与严格边界（给开发 Agent 的明确指令）

本分片锁定 `nerv` L0 的三条架构红线——**Speed 0 纯度静态门禁**、**跨速度层因果与三身份/三时间事件信封**、以及**核心零 `nib` 的三大运行时 SPI**：

1. **`tools/hookspurity`**：基于 `golang.org/x/tools/go/analysis` 实现 `HP001`–`HP005` 五条纯度静态检查规则，守护 `internal/actor/<name>/domain` 与 `internal/domain`（含子包），从编译期封死 `time.Now()`、随机数、网络/OS I/O、并发原语与可变服务状态。
2. **`internal/protocol`**：**仅导入 Go 标准库（零第三方依赖、零 `internal/*` 反向依赖）**，定义 `ClaimCheckThresholdBytes = 4096`、`ValidateDigest`、`EventEnvelope`（三身份 + 三时间严格隔离）、六元组因果信封 `CausalEnvelope`、Actor 发件箱与唤醒信封（`OutboxEnvelope`、`WakeEnvelope`）、`HandoffBoundary`、`Publisher` 接口、确定性 4×4 消账转移表 `LookupOutboxTransition` 与毒丸分类器 `ClassifyAckVerdict`。
3. **`internal/spi`**：**仅导入 Go 标准库 + `internal/protocol`（单向无环 DAG，零第三方依赖、零 `nib` 导入）**，定义三大运行时解耦接口——`CollectorHost`、`ActionRunner`、`BlobStore`（直接复用/重导出 `protocol.ClaimCheckThresholdBytes` 与 `protocol.ValidateDigest`），固化 `ExecutionClass`、`RequireLocalSafe` 与 `ErrNibRequired`。

- **绝对禁止事项**：
  - **严禁**在仓库根目录创建 `cmd/`（`hookspurity` 入口必须放在 `tools/hookspurity/cmd/hookspurity/main.go`）；
  - **严禁**在 `internal/protocol` 中导入任何非标准库包（包括 `internal/spi`，杜绝循环依赖）；
  - **严禁**在 `internal/spi` 中导入任何第三方包、任何 `nib` 包或实现具体 SQLite/HTTP/文件系统逻辑；
  - **严禁**引入 CGo。

---

## 2. 精确文件清单（共 16 个文件，禁止增删改名）

| 操作 | 相对路径 | 包名 | 职责说明 |
| :---: | :--- | :--- | :--- |
| Create | `tools/hookspurity/analyzer.go` | `hookspurity` | 导出 `var Analyzer = &analysis.Analyzer{...}`，拆分辅助函数实现 `HP001`–`HP005`（满足 `funlen <= 80`） |
| Create | `tools/hookspurity/analyzer_test.go` | `hookspurity_test` | `analysistest.Run` 正/反/跳过夹具 + 非标准库前缀表驱动测试 |
| Create | `tools/hookspurity/testdata/src/nerv/internal/domain/valid.go` | `domain` | `internal/domain` 正例夹具（零指针接收者纯值状态、纯标量服务 + `*slog.Logger`、`net/url` 放行） |
| Create | `tools/hookspurity/testdata/src/nerv/internal/actor/sample/domain/bad.go` | `domain` | Actor `domain` 反例夹具（逐行 `// want "\[HP00X\]"` 覆盖 `HP001`–`HP005` 含别名/嵌套字段/命名底层 map） |
| Create | `tools/hookspurity/testdata/src/nerv/internal/other/skip.go` | `other` | 非 `domain` 包夹具（含 `sync.Mutex` 与 `time.Now()`，断言零告警） |
| Create | `tools/hookspurity/cmd/hookspurity/main.go` | `main` | `func main() { singlechecker.Main(hookspurity.Analyzer) }` |
| Create | `internal/protocol/event.go` | `protocol` | `ClaimCheckThresholdBytes`、`ValidateDigest`、`EventEnvelope`、`CausalEnvelope`、`Validate()`、`EffectiveEvidenceKey()` |
| Create | `internal/protocol/envelope.go` | `protocol` | `HandoffBoundary`、`OutboxEnvelope`、`WakeEnvelope`、`AckVerdict`、`Publisher` 接口与哨兵错误 |
| Create | `internal/protocol/table.go` | `protocol` | `OutboxState`、`OutboxDirective`、`LookupOutboxTransition`（4×4 穷举表）与 `ClassifyAckVerdict` |
| Create | `internal/protocol/protocol_test.go` | `protocol_test` | 全字段校验、4×4 状态表完备性与 5 探针对抗矩阵 `TestProtocol_Adversarial` |
| Create | `internal/spi/collector.go` | `spi` | `DeliveryGuarantee`、`EventSink`、`CollectorSpec`（含 `Validate()`）、`CollectorHost` 接口 |
| Create | `internal/spi/action.go` | `spi` | `IdempotencyClass`、`ExecutionClass`、`ActionStatus`、`ActionRequest`（含 `Validate()`）、`ActionReceipt`、`ActionRunner`、`RequireLocalSafe`、`ErrNibRequired` |
| Create | `internal/spi/blob.go` | `spi` | 重导出 `ClaimCheckThresholdBytes` 与 `ValidateDigest`、`BlobRef`、`BlobStore` 接口 |
| Create | `internal/spi/spi_test.go` | `spi_test` | 三大 SPI `Validate()`、`RequireLocalSafe` 边界、`ValidateDigest` 与 5 探针对抗矩阵 `TestSPI_Adversarial` |
| Modify | `go.mod` | — | 仅引入 `golang.org/x/tools`（供 `tools/hookspurity` 使用） |
| Create | `go.sum` | — | 由 `go mod tidy` 生成的依赖校验和文件 |

---

## 3. 保姆级实现细则

### 3.1 `tools/hookspurity/analyzer.go`

> 为满足 `.golangci.yml`（`funlen <= 80`、`gocognit <= 30`），必须将 `HP001`–`HP005` 拆分为独立私有函数（`checkImports`、`checkConcurrencyAST`、`checkPkgVars`、`checkNondeterminism`、`checkServiceStructs`）。

- **目标包匹配**（兼容 `analysistest` 临时 `nerv/...` 路径与真实 `github.com/lonegunmanb/nerv/...` 路径，跳过 `*_test` 包及 `*_test.go` 文件）：
  ```go
  func isTargetDomainPkg(pkg *types.Package) bool {
      if pkg == nil || strings.HasSuffix(pkg.Name(), "_test") {
          return false
      }
      p := filepath.ToSlash(pkg.Path())
      if p == "internal/domain" || strings.HasSuffix(p, "/internal/domain") || strings.Contains(p, "/internal/domain/") {
          return true
      }
      return strings.Contains(p, "/internal/actor/") && strings.HasSuffix(p, "/domain")
  }
  ```
- **五条静态规则**：
  - **`HP001`（并发原语）**：禁导入 `"sync"`、`"sync/atomic"`、`"golang.org/x/sync"`（及 `"golang.org/x/sync/"`）；禁 `*ast.GoStmt`、`*ast.ChanType`、`*ast.SendStmt`、`<-` 接收表达式。
  - **`HP002`（外部 I/O、随机源与运行时导入）**：
    - 精确黑名单：`"context"`、`"os"`、`"syscall"`、`"unsafe"`、`"reflect"`、`"net"`、`"io/ioutil"`、`"database/sql"`、`"plugin"`、`"runtime"`、`"hash/maphash"`、`"log"`（**白名单放行 `"log/slog"`**）、`"math/rand"`、`"math/rand/v2"`、`"crypto/rand"`（在导入层直接封死随机源，防别名或函数值逃逸）；
    - 前缀/子包黑名单：`"github.com/dapr/"`、`"os/"`、`"runtime/"`、`"io/fs"`、`"path/filepath"`、`"database/"`、`"net/"`（**唯一白名单豁免 `"net/url"` 与 `"net/netip"`**），以及本仓非纯包匹配（精确等于或带 `/` 前缀/后缀）：`internal/actorrt`、`internal/relay`、`internal/runtime`（含子包）、`internal/spi`、`internal/tlcrunner`、`adapters/`。非标准库路径在 `analyzer_test.go` 用纯函数表驱动单测覆盖（不在 `testdata/` 中导入第三方包）。
  - **`HP003`（包级可变 `var`）**：拦截顶层 `var`，仅豁免 `_` 与单变量 `var ErrX = errors.New("...")`（经 `pass.TypesInfo` 确认 `errors.New` 且唯一参数为 `*ast.BasicLit`）。
  - **`HP004`（物理时钟、睡眠与随机调用）**：通过 `pass.TypesInfo.ObjectOf(ident)` 解析 `*types.Func`（免疫 `import t "time"; t.Now()` 别名绕过！），拦截 `pkg.Path() == "time"` 且函数名属于 `{"Now","Since","Until","Sleep","After","Tick","NewTimer","NewTicker","AfterFunc"}`，以及 `math/rand`、`math/rand/v2`、`crypto/rand` 全部调用（`time.Date`/`t.Add`/`t.Before` 放行）。
  - **`HP005`（服务接收者可变字段与原地篡改）**：
    - 结构体归类严格按**“是否定义了至少一个指针接收者方法 `func (s *T) M(...)`”**判定（零指针接收者方法的纯值结构体豁免，绝不按方法名豁免）；
    - 检查 `serviceStructs` 所有字段（穿透嵌套值结构体）：先放行命名类型 `*log/slog.Logger`，随后对 **`field.Type().Underlying()`** 检查，凡底层为 `*types.Map`、`*types.Slice`、`*types.Chan`、`*types.Signature`、`*types.Pointer`、`*types.Interface` 一律报 `HP005`（拦截 `type cache map[string]int` 命名包装绕过！）；
    - 在指针接收者方法体内，对赋值左侧、`IncDecStmt`、`&expr` 取址表达式**递归剥离任意层级的 `*ast.SelectorExpr` 链**（如 `s.sub.field = x`、`s.sub.n++`、`&s.sub.field`）追溯到根标识符 `recvVar`，违者报 `HP005`。

### 3.2 `internal/protocol/`（零非标依赖；遵循 `tmgocheck` `dtoomitempty`：切片/map 字段不加 `omitempty`）

- **`event.go`**：
  - `const ClaimCheckThresholdBytes = 4096`
  - `func ValidateDigest(digest string) error`：严格要求 `"sha256:"` 前缀 + 恰好 64 位小写十六进制字符 `[0-9a-f]`（拦截路径穿越 `../`、大写字符与长度错误）。
  - `EventEnvelope`：
    ```go
    type EventEnvelope struct {
        EventID      string     `json:"event_id"`
        RootEventIDs []string   `json:"root_event_ids"`
        EvidenceKey  string     `json:"evidence_key,omitempty"`
        OccurredAt   *time.Time `json:"occurred_at,omitempty"`
        ObservedAt   time.Time  `json:"observed_at"`
        IngestedAt   time.Time  `json:"ingested_at,omitzero"` // 仅审计落盘时间，静态禁止用于 Speed 0 逻辑
        SignalType   string     `json:"signal_type"`
        SignalName   string     `json:"signal_name"`
        ResourceKey  string     `json:"resource_key"`
        Payload      []byte     `json:"payload"`
        PayloadRef   string     `json:"payload_ref,omitempty"`
    }
    ```
    - `Validate() error`：
      1. `EventID`、`SignalType`、`SignalName`、`ResourceKey` 经 `strings.TrimSpace` 后均须非空；
      2. `ObservedAt.IsZero()` 返回错误；
      3. `len(RootEventIDs) == 0` 返回错误；逐项校验 `strings.TrimSpace(id) != ""` 且不允许重复 ID；
      4. `len(Payload) == 0 && strings.TrimSpace(PayloadRef) == ""` 返回错误（载荷与引用不可同时为空）；`len(Payload) > ClaimCheckThresholdBytes` 返回错误（恰好 `4096` 允许，`4097` 拒绝）；若 `PayloadRef != ""` 必须通过 `ValidateDigest(PayloadRef)`。
    - `EffectiveEvidenceKey() (string, error)`：若 `strings.TrimSpace(EvidenceKey) != ""` 返回它；否则当 `len(RootEventIDs) == 1` 且非空时返回 `RootEventIDs[0]`；当 `len(RootEventIDs) == 0` 或 `len(RootEventIDs) > 1` 且缺显式 `EvidenceKey` 时返回明确错误。
  - `CausalEnvelope`：
    ```go
    type CausalEnvelope struct {
        ResourceKey      string `json:"resource_key"`
        EventID          string `json:"event_id"`
        OperationID      string `json:"operation_id"`
        PlanRevision     string `json:"plan_revision"`
        SnapshotRevision uint64 `json:"snapshot_revision"`
        AuthzEpoch       uint64 `json:"authz_epoch"`
    }
    ```
    - `Validate() error`：4 个字符串字段经 `strings.TrimSpace` 后均非空且 `AuthzEpoch > 0`。
- **`envelope.go`**：
  - 哨兵错误：`ErrPoisonPill = errors.New("protocol: poison pill")`、`ErrStaleEpoch = errors.New("protocol: stale epoch")`；
  - `type HandoffBoundary string`，常量：`BoundaryGateToReflex HandoffBoundary = "gate_to_reflex"`、`BoundaryTimeoutToReflex HandoffBoundary = "timeout_to_reflex"`、`BoundaryReflexToDownstream HandoffBoundary = "reflex_to_downstream"`、`BoundaryActorToSelf HandoffBoundary = "actor_to_self"`；
  - `OutboxEnvelope`：`{Seq uint64, Boundary HandoffBoundary, SourceActorType string, SourceActorID string, TargetActorType string, TargetActorID string, TargetMethod string, OperationID string, AuthzEpoch uint64, Payload []byte}`（含 `Validate() error`，校验 5 个 actor/method 字符串与 `OperationID` 非空白、`Boundary` 合法、`Seq > 0`、`AuthzEpoch > 0`）；
  - `WakeEnvelope`：`{TargetActorType string, TargetActorID string, TargetMethod string, Reason string, AuthzEpoch uint64}`（含 `Validate() error`，校验 `TargetActorType`/`TargetActorID`/`TargetMethod` 非空白且 `AuthzEpoch > 0`）；
  - `type Publisher interface { PublishOutbox(ctx context.Context, env OutboxEnvelope) error; PublishWake(ctx context.Context, env WakeEnvelope) error }`。
- **`table.go`**：
  - `OutboxState`：`OutboxPending`、`OutboxDispatched`、`OutboxAcked`、`OutboxDeadLetter`；
  - `AckVerdict`：`AckOK`、`AckRetryable`、`AckPoisonPill`、`AckStaleEpoch`；
  - `OutboxDirective`：`DirectiveAdvance`、`DirectiveRetry`、`DirectiveDeadLetter`、`DirectiveDropStale`、`DirectiveInvalid`；
  - **精确 4×4 `LookupOutboxTransition(state, verdict)` 映射表**：
    - `OutboxPending` / `OutboxDispatched` + `AckOK` → `(OutboxAcked, DirectiveAdvance)`
    - `OutboxPending` / `OutboxDispatched` + `AckRetryable` → `(OutboxDispatched, DirectiveRetry)`
    - `OutboxPending` / `OutboxDispatched` + `AckPoisonPill` → `(OutboxDeadLetter, DirectiveDeadLetter)`
    - `OutboxPending` / `OutboxDispatched` + `AckStaleEpoch` → `(OutboxAcked, DirectiveDropStale)`
    - `OutboxAcked` / `OutboxDeadLetter` + 任意 `AckVerdict` → `(state, DirectiveInvalid)`（终态永不逆转）
    - 未知 `state` 或未知 `verdict` → `(state, DirectiveInvalid)`；
  - `ClassifyAckVerdict(err error) AckVerdict`：`nil -> AckOK`、`errors.Is(err, ErrStaleEpoch) -> AckStaleEpoch`、`errors.Is(err, ErrPoisonPill) -> AckPoisonPill`、其余非空错误 `-> AckRetryable`。

### 3.3 `internal/spi/`（仅导入 Go 标准库 + `internal/protocol`）

- **`collector.go`**：
  - `DeliveryGuarantee`：`DeliveryEvent`、`DeliveryStateSnapshot`、`DeliverySample`；
  - `type EventSink func(ctx context.Context, ev protocol.EventEnvelope) error`；
  - `CollectorSpec`：`{ID string, Provider string, SignalType string, Execution ExecutionClass, Guarantee DeliveryGuarantee, PollInterval time.Duration, ConfigJSON []byte}`（`Validate() error` 校验 `ID`/`Provider`/`SignalType` 非空白、枚举合法、`PollInterval >= 0`）；
  - `type CollectorHost interface { Start(ctx context.Context, spec CollectorSpec, sink EventSink) error; Stop(ctx context.Context, collectorID string) error; Kind() string }`。
- **`action.go`**：
  - `IdempotencyClass`：`IdempotencyIdempotent`、`IdempotencyReconcilable`、`IdempotencyNonReplayable`；
  - `ExecutionClass`：`ExecutionPureNetworkIO`（允许留在 `nerv` 本地执行，含轻量 HTTP/gRPC 轮询与有界 API 调用）、`ExecutionComplexOffload`（沙箱/Shell/容器/重型 SDK/无头浏览器/`<= 120s` `task`，**必须卸载给 `nib`**）；
  - `ActionStatus`：`ActionStatusSucceeded`、`ActionStatusFailed`、`ActionStatusPending`、`ActionStatusUnknown`、`ActionStatusConflict`；
  - `var ErrNibRequired = errors.New("spi: execution class requires nib adapter")`；
  - `func RequireLocalSafe(exec ExecutionClass) error`：仅 `ExecutionPureNetworkIO` 返回 `nil`，其余（含 `ExecutionComplexOffload` 与未知枚举）一律返回 `ErrNibRequired`；
  - `ActionRequest`：`{Causal protocol.CausalEnvelope, Provider string, ActionType string, Idempotency IdempotencyClass, Execution ExecutionClass, Timeout time.Duration, PayloadJSON []byte}`（`Validate() error` 校验 `Causal.Validate()`、`Provider`/`ActionType` 非空白、枚举合法、`Timeout >= 0`）；
  - `ActionReceipt`：`{OperationID string, Status ActionStatus, RemoteRef string, ErrorMessage string, ObservedAt time.Time}`（纯可序列化 DTO，不夹带 `error` 接口）；
  - `type ActionRunner interface { Execute(ctx context.Context, req ActionRequest) (ActionReceipt, error); Reconcile(ctx context.Context, operationID string, remoteRef string) (ActionReceipt, error); Kind() string }`。
- **`blob.go`**：
  - `const ClaimCheckThresholdBytes = protocol.ClaimCheckThresholdBytes`
  - `func ValidateDigest(digest string) error { return protocol.ValidateDigest(digest) }`
  - `BlobRef`：`{Digest string, SizeBytes int64, ContentType string}`（含 `Validate() error`）；
  - `type BlobStore interface { Put(ctx context.Context, data []byte, contentType string) (BlobRef, error); Get(ctx context.Context, digest string) ([]byte, error); Stat(ctx context.Context, digest string) (BlobRef, error); Delete(ctx context.Context, digest string) error }`。

---

## 4. 必测用例与 5 探针对抗矩阵（Red-First TDD）

1. **`tools/hookspurity/analyzer_test.go`**：
   - `analysistest.Run` 验证 `valid.go` 零告警、`bad.go` 精准命中 `HP001`–`HP005`（含 `import t "time"; t.Now()` 别名、`type cache map[string]int` 命名底层类型、`s.sub.field = 1` 嵌套字段写）、`skip.go` 非 `domain` 包零告警；
   - 纯函数表驱动单测覆盖 `isForbiddenImport` 对 `"github.com/dapr/go-sdk"`、`".../internal/actorrt"`、`".../internal/spi"`、`".../adapters/nib"`、`"net/url"`（放行）、`"log/slog"`（放行）的精确判定。
2. **`internal/protocol/protocol_test.go`（含 `TestProtocol_Adversarial`）**：
   - `EventEnvelope.Validate()`：空白 `EventID`/`SignalType`/`ResourceKey`、空/含空白/含重复 `RootEventIDs`、零值 `ObservedAt`、`Payload` 与 `PayloadRef` 同空、`len(Payload) == 4096` 通过、`4097` 拒绝、非法 `PayloadRef` 拒绝；
   - `EffectiveEvidenceKey()`：单根自动回退、空根报错、多根缺显式 `EvidenceKey` 报错、多根带显式键返回显式键；
   - `CausalEnvelope.Validate()`、`OutboxEnvelope.Validate()`、`WakeEnvelope.Validate()` 边界与空白串拦截；
   - `LookupOutboxTransition` 穷举全部 4×4 + 未知枚举组合，验证终态不可逆；`ClassifyAckVerdict` 验证多层 `%w` 包装错误。
3. **`internal/spi/spi_test.go`（含 `TestSPI_Adversarial`）**：
   - `RequireLocalSafe`：仅 `ExecutionPureNetworkIO` 放行，其余均返回 `ErrNibRequired`；
   - `CollectorSpec.Validate()` / `ActionRequest.Validate()` / `BlobRef.Validate()`：覆盖负时长 `PollInterval < 0` / `Timeout < 0`、非法枚举、嵌套 `Causal.Validate()` 失败传播；
   - `ValidateDigest` 拦截路径穿越（`"sha256:../../etc/passwd"`）、大写十六进制、长度不足 64 位与空串。
4. **全局质检收口**：
   - 确保 `internal/protocol`、`internal/spi`、`tools/hookspurity` 所有导出函数/方法均在各自单测中调用（满足 `001b` 的 `deadcode -test` 零告警）；
   - 执行 `go run ./scripts/check-go-quality.go --full`，确认 `hookspurity` 自动激活、`tmgocheck` + `depguard` + `deadcode` + 全单测全绿通过（耗时 `< 30s`）。
