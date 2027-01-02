package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/lang/modfetch"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	pgstore "github.com/lonegunmanb/nerv/internal/store/postgres"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/erya"
	"github.com/lonegunmanb/nerv/providers/github"
	nibprovider "github.com/lonegunmanb/nerv/providers/nib"
	"github.com/lonegunmanb/nerv/providers/r42"
	"github.com/lonegunmanb/nerv/providers/sofa"
	"github.com/lonegunmanb/nerv/providers/typesafe"
	"github.com/spf13/cobra"
	"github.com/zclconf/go-cty/cty"
)

const (
	ExitOK                     = 0
	ExitRuntimeError           = 1
	ExitUsageOrValidationError = 2
)

type ExitError struct {
	Code   int
	Err    error
	Silent bool
}

func (e *ExitError) Error() string { return e.Err.Error() }
func (e *ExitError) Unwrap() error { return e.Err }

type Options struct {
	ModuleFetcher  modfetch.RemoteFetcher
	Version        string
	Registry       *lang.SchemaRegistry
	Runner         spi.ActionRunner
	Blobs          spi.BlobStore
	StoreRegistry  *store.Registry
	Providers      *plugin.Registry
	Secrets        plugin.SecretResolver
	IngressSecrets interface {
		StoreIngressSecret(ctx context.Context, name, value string) (string, error)
		DeleteIngressSecret(ctx context.Context, source string) error
	}
	HTTPClient *http.Client
	DBOpeners  map[string]SQLDBOpener
	Now        func() time.Time
}

func NewRootCmd(opts Options) *cobra.Command {
	version := opts.Version
	if version == "" {
		version = "dev"
	}
	cmd := &cobra.Command{
		Use:           "nerv",
		Short:         "The Machine's autonomous nervous system control plane",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}
	cmd.AddCommand(newValidateCmd(opts), newPlanCmd(opts), newInitCmd(opts), newReplayCmd(opts), newWatchCmd(opts), newDBCmd(opts), newServerCmd(opts))
	return cmd
}

func buildValidateOptions(baseDir, stateDir string, nib bool) lang.ValidateOptions {
	return lang.ValidateOptions{
		NibEnabled:     nib,
		ModuleResolver: modfetch.NewLockedModuleResolver(baseDir, stateDir),
	}
}

// DefaultStoreRegistry returns a fresh registry with the built-in storage
// drivers. Openers explicitly avoid returning a typed-nil Store on failure.
func DefaultStoreRegistry() *store.Registry {
	reg := store.NewRegistry()
	if err := reg.Register("sqlite", openSQLiteWithRetry); err != nil {
		panic(fmt.Sprintf("cli: register sqlite store driver: %v", err))
	}
	if err := reg.Register("postgres", func(ctx context.Context, dsn string) (store.Store, error) {
		st, err := pgstore.Open(ctx, dsn)
		if err != nil {
			return nil, err
		}
		return st, nil
	}); err != nil {
		panic(fmt.Sprintf("cli: register postgres store driver: %v", err))
	}
	if err := reg.Register("memory", func(context.Context, string) (store.Store, error) {
		return store.NewMemStore(), nil
	}); err != nil {
		panic(fmt.Sprintf("cli: register memory store driver: %v", err))
	}
	return reg
}

func openSQLiteWithRetry(ctx context.Context, dsn string) (store.Store, error) {
	var lastErr error
	for attempt := 0; attempt < 20; attempt++ {
		st, err := local.OpenSQLiteStore(ctx, dsn)
		if err == nil {
			return st, nil
		}
		lastErr = err
		if !isSQLiteBusyError(err) || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(10+attempt*10) * time.Millisecond):
		}
	}
	return nil, lastErr
}

func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") || strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "(261)")
}

// DefaultProviderRegistry returns a fresh registry with the built-in providers.
func DefaultProviderRegistry() *plugin.Registry {
	reg := plugin.NewRegistry()
	for _, provider := range []plugin.Provider{
		github.NewProvider(),
		sofa.NewProvider(),
		typesafe.NewProvider(),
		erya.NewProvider(),
		r42.NewProvider(),
		nibprovider.NewProvider(),
	} {
		if err := reg.Register(provider); err != nil {
			panic(fmt.Sprintf("cli: register default provider %s: %v", provider.Name(), err))
		}
	}
	return reg
}

// buildSchemaRegistry layers provider schemas ahead of the remaining Step 1 and
// offload schemas, skipping any provider-owned schema that is already present.
func buildSchemaRegistry(opts Options, providers *plugin.Registry) (*lang.SchemaRegistry, error) {
	if opts.Registry != nil {
		return opts.Registry, nil
	}
	if providers == nil {
		providers = DefaultProviderRegistry()
	}
	reg := lang.NewSchemaRegistry()
	if err := providers.RegisterSchemas(reg); err != nil {
		return nil, err
	}
	if err := registerStep1Schemas(reg); err != nil {
		return nil, err
	}
	return reg, nil
}

func Execute(ctx context.Context, args []string, stdout, stderr io.Writer, opts Options) int {
	cmd := NewRootCmd(opts)
	if args == nil {
		args = []string{}
	}
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	err := cmd.ExecuteContext(ctx)
	if err == nil {
		return ExitOK
	}
	var exitErr *ExitError
	if errors.As(err, &exitErr) {
		if !exitErr.Silent {
			msg := err.Error()
			if !strings.Contains(msg, "error:") {
				msg = "error: " + msg
			}
			_, _ = fmt.Fprintln(cmd.ErrOrStderr(), msg)
		}
		return exitErr.Code
	}
	_, _ = fmt.Fprintln(cmd.ErrOrStderr(), err)
	return ExitUsageOrValidationError
}

func noArgs(cmd *cobra.Command, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("%q accepts no arguments", cmd.CommandPath())
	}
	return nil
}

func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return Execute(ctx, args, stdout, stderr, Options{})
}

func writeJSON(w io.Writer, value any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(value)
}

func diagnosticItems(diags hcl.Diagnostics) []DiagnosticItem {
	items := make([]DiagnosticItem, 0, len(diags))
	for _, diag := range diags {
		if diag == nil {
			continue
		}
		items = append(items, DiagnosticItem{
			Severity: diagnosticSeverity(diag.Severity),
			Summary:  diag.Summary,
			Detail:   diag.Detail,
		})
	}
	return items
}

func diagnosticSeverity(severity hcl.DiagnosticSeverity) string {
	switch severity {
	case hcl.DiagWarning:
		return "warning"
	case hcl.DiagError:
		return "error"
	default:
		return "invalid"
	}
}

// DefaultStep1Registry returns a fresh deterministic registry for the Step 1
// schemas used by the validate, plan, and replay subcommands.
func DefaultStep1Registry() *lang.SchemaRegistry {
	reg := lang.NewSchemaRegistry()
	if err := registerStep1Schemas(reg); err != nil {
		panic(err.Error())
	}
	return reg
}

func registerStep1Schemas(reg *lang.SchemaRegistry) error {
	schemas := append(step1PureNetworkSchemas(), step1OffloadSchemas()...)
	for _, schema := range schemas {
		if _, exists := reg.Lookup(schema.Kind, schema.TypeName); exists {
			continue
		}
		if err := reg.Register(schema); err != nil {
			return fmt.Errorf("cli: register default step 1 schema %s/%s: %w", schema.Kind, schema.TypeName, err)
		}
	}
	return nil
}

func step1PureNetworkSchemas() []lang.BlockSchema {
	str, num, boolean := cty.String, cty.Number, cty.Bool
	merge := step1Schema(lang.KindReflex, "github_merge_pr", map[string]cty.Type{
		"repo": str, "pr_number": num, "expected_head_sha": str, "verify_labels": cty.List(str), "merge_method": str,
	}, nil)
	merge.Idempotency = spi.IdempotencyReconcilable
	return []lang.BlockSchema{
		step1Schema(lang.KindSignal, "sofa_run_event",
			map[string]cty.Type{"run_id": str},
			map[string]cty.Type{"run_id": str, "status": str, "terminal_at": str}),
		step1Schema(lang.KindSignal, "github_pr_state",
			map[string]cty.Type{"repo": str},
			map[string]cty.Type{"pr_number": num, "updated_at_seq": num, "head_sha": str, "state": str, "labels": cty.List(str)}),
		step1Schema(lang.KindSignal, "github_checks_rollup",
			map[string]cty.Type{"repo": str},
			map[string]cty.Type{"pr_number": num, "check_eval_seq": num, "head_sha": str, "all_required_passed": boolean}),
		step1Schema(lang.KindSignal, "github_pr_review",
			map[string]cty.Type{"repo": str, "reviewer": str},
			map[string]cty.Type{"pr_number": num, "submitted_at_seq": num, "commit_sha": str, "verdict": str}),
		step1Schema(lang.KindSignal, "mail_message",
			map[string]cty.Type{"folder": str},
			map[string]cty.Type{"body": str, "extracted_order_id": str, "occurred_at": str, "artifact_ref": str}),
		step1Schema(lang.KindSignal, "logistics_carrier_event",
			map[string]cty.Type{"region": str},
			map[string]cty.Type{"order_id": str, "status": str, "status_seq": num, "occurred_at": str, "artifact_ref": str}),
		step1Schema(lang.KindSignal, "erp_goods_receipt",
			map[string]cty.Type{"warehouse_group": str},
			map[string]cty.Type{"order_id": str, "occurred_at": str, "artifact_ref": str}),
		step1Schema(lang.KindSignal, "github_issue_comment",
			map[string]cty.Type{"repo": str},
			map[string]cty.Type{"author_role": str, "body": str, "issue_number": num}),
		step1JudgeSchema(),
		step1Schema(lang.KindReflex, "github_issue_comment",
			map[string]cty.Type{"repo": str, "issue_number": num, "body": str}, nil),
		merge,
		step1Schema(lang.KindReflex, "sofa_new_run",
			map[string]cty.Type{"plan_file": str, "envs": cty.Map(str), "module_source": str, "variables": cty.Map(str)},
			map[string]cty.Type{"run_id": str, "observed_at": str, "issue_number": num}),
		step1Schema(lang.KindReflex, "mail_send_alert",
			map[string]cty.Type{"to": cty.List(str), "subject": str, "attachments": cty.List(str)}, nil),
	}
}

func step1OffloadSchemas() []lang.BlockSchema {
	task := step1Schema(lang.KindTask, "nib_inspect_repo", nil, nil)
	task.Execution = spi.ExecutionComplexOffload
	task.MaxTimeout = 120 * time.Second
	reflex := step1Schema(lang.KindReflex, "nib_run_task", map[string]cty.Type{"payload": cty.String}, nil)
	reflex.Idempotency = spi.IdempotencyNonReplayable
	reflex.Execution = spi.ExecutionComplexOffload
	return []lang.BlockSchema{task, reflex}
}

func step1JudgeSchema() lang.BlockSchema {
	schema := step1Schema(lang.KindJudge, "typesafe_noul", map[string]cty.Type{
		"text":      cty.String,
		"questions": cty.Map(cty.String),
	}, nil)
	schema.DynamicAnswerAttr = "questions"
	schema.DynamicAnswerKind = lang.AnswerProb
	return schema
}

func step1Schema(kind lang.BlockKind, typ string, attrs, outputs map[string]cty.Type) lang.BlockSchema {
	provider, _, _ := strings.Cut(typ, "_")
	schema := lang.BlockSchema{
		Kind:      kind,
		Provider:  provider,
		TypeName:  typ,
		Execution: spi.ExecutionPureNetworkIO,
		Outputs:   outputs,
	}
	if kind == lang.KindReflex {
		schema.Idempotency = spi.IdempotencyIdempotent
	}
	if len(attrs) > 0 {
		schema.Attributes = make(map[string]lang.AttrSchema, len(attrs))
		for name, attrType := range attrs {
			schema.Attributes[name] = lang.AttrSchema{Name: name, Type: attrType}
		}
	}
	return schema
}
