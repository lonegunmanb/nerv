// Package conformance contains the shared provider contract suite. It is
// isolated from the production pkg/plugin package so the testing dependency
// never leaks into provider binaries.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	unknownConformanceType          = "__unknown_nerv_type__"
	unknownConformanceTypeSuffix    = "_undeclared_conformance_type"
	malformedCursor                 = "{not-json"
	malformedRemoteRef              = "invalid.prefix:../bad"
	defaultCancellationPromptBudget = 2 * time.Second
)

// PollerFixture describes one signal implementation and its dependencies.
type PollerFixture struct {
	Spec      spi.CollectorSpec
	Deps      plugin.ProviderDeps
	ErrorSpec *spi.CollectorSpec
}

// ActionFixture describes one action implementation and its dependencies.
type ActionFixture struct {
	ActionType      string
	ConfigJSON      []byte
	ErrorCfgJSON    []byte
	Deps            plugin.ProviderDeps
	SampleRequest   spi.ActionRequest
	SampleRemoteRef string
}

// ProviderFixture supplies all signal and action cases belonging to a provider.
type ProviderFixture struct {
	Provider            plugin.Provider
	CanarySecret        string
	AllowComplexOffload bool
	Pollers             []PollerFixture
	Actions             []ActionFixture
}

// RunProviderConformance runs the standard provider contract groups.
func RunProviderConformance(t *testing.T, fx ProviderFixture) {
	t.Helper()
	for _, tc := range []struct {
		name  string
		check func(ProviderFixture) error
	}{
		{name: "MetadataAndSchemas", check: CheckMetadataAndSchemas},
		{name: "UnknownTypeRejection", check: CheckUnknownTypeRejection},
		{name: "RequireLocalSafeFailClosed", check: CheckRequireLocalSafeFailClosed},
		{name: "ZeroSecretLeakage", check: CheckZeroSecretLeakage},
		{name: "MalformedInputsFailClosed", check: CheckMalformedInputsFailClosed},
		{name: "ContextCancellation", check: CheckContextCancellation},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Helper()
			if err := tc.check(fx); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
		})
	}
}

// CheckMetadataAndSchemas verifies provider identity, schema validity,
// registry compatibility, execution class, and primitive fixture coverage.
func CheckMetadataAndSchemas(fx ProviderFixture) error {
	return withCanaryRedaction(fx, checkMetadataAndSchemas(fx))
}

func checkMetadataAndSchemas(fx ProviderFixture) error {
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	schemas := provider.Schemas()
	seen := make(map[schemaIdentity]struct{}, len(schemas))
	signals := make(map[string]struct{})
	reflexes := make(map[string]struct{})
	for _, schema := range schemas {
		if err := validateSchema(name, schema, fx.AllowComplexOffload); err != nil {
			return err
		}
		key := schemaIdentity{kind: schema.Kind, typeName: schema.TypeName}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("conformance: provider %q declared duplicate schema %s %q", name, schema.Kind, schema.TypeName)
		}
		seen[key] = struct{}{}
		switch schema.Kind {
		case plugin.KindSignal:
			signals[schema.TypeName] = struct{}{}
		case plugin.KindReflex:
			reflexes[schema.TypeName] = struct{}{}
		}
	}
	if len(schemas) == 0 {
		return fmt.Errorf("conformance: provider %q declares no schemas", name)
	}
	if err := checkSchemaRegistration(provider, fx.CanarySecret); err != nil {
		return err
	}
	return checkPrimitiveCoverage(name, signals, reflexes, fx)
}

// CheckUnknownTypeRejection verifies providers reject both the sentinel and
// well-formed but undeclared primitive types.
func CheckUnknownTypeRejection(fx ProviderFixture) error {
	return withCanaryRedaction(fx, checkUnknownTypeRejection(fx))
}

func checkUnknownTypeRejection(fx ProviderFixture) error {
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	for _, unknownType := range unknownPrimitiveTypes(name, provider.Schemas()) {
		if err := checkUnknownSignalRejected(provider, name, unknownType, fx); err != nil {
			return err
		}
		if err := checkUnknownActionRejected(provider, name, unknownType, fx); err != nil {
			return err
		}
	}
	return nil
}

func checkUnknownSignalRejected(provider plugin.Provider, name, unknownType string, fx ProviderFixture) error {
	spec := spi.CollectorSpec{
		ID:         "conformance-unknown-signal",
		Provider:   name,
		SignalType: unknownType,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
	}
	deps := plugin.ProviderDeps{}
	if len(fx.Pollers) > 0 {
		spec.ConfigJSON = cloneBytes(fx.Pollers[0].Spec.ConfigJSON)
		deps = fx.Pollers[0].Deps
	} else if len(fx.Actions) > 0 {
		spec.ConfigJSON = cloneBytes(fx.Actions[0].ConfigJSON)
		deps = fx.Actions[0].Deps
	}
	_, err := provider.NewPoller(spec, deps)
	if err == nil {
		return fmt.Errorf("conformance: provider %q accepted unknown signal type %q", name, unknownType)
	}
	if leak := rejectCanary(err, fx.CanarySecret, fmt.Sprintf("provider %q unknown signal type %q", name, unknownType)); leak != nil {
		return leak
	}
	return nil
}

func checkUnknownActionRejected(provider plugin.Provider, name, unknownType string, fx ProviderFixture) error {
	var cfg []byte
	deps := plugin.ProviderDeps{}
	if len(fx.Actions) > 0 {
		cfg = cloneBytes(fx.Actions[0].ConfigJSON)
		deps = fx.Actions[0].Deps
	} else if len(fx.Pollers) > 0 {
		deps = fx.Pollers[0].Deps
	}
	_, err := provider.NewActionHandler(unknownType, cfg, deps)
	if err == nil {
		return fmt.Errorf("conformance: provider %q accepted unknown action type %q", name, unknownType)
	}
	if leak := rejectCanary(err, fx.CanarySecret, fmt.Sprintf("provider %q unknown action type %q", name, unknownType)); leak != nil {
		return leak
	}
	return nil
}

// CheckRequireLocalSafeFailClosed verifies providers reject complex offload
// locally unless explicitly allowed (for example by a Step 7 nib provider).
func CheckRequireLocalSafeFailClosed(fx ProviderFixture) error {
	return withCanaryRedaction(fx, checkRequireLocalSafeFailClosed(fx))
}

func checkRequireLocalSafeFailClosed(fx ProviderFixture) error {
	if fx.AllowComplexOffload {
		return nil
	}
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	for i, af := range fx.Actions {
		scope := fmt.Sprintf("provider %q action fixture %d (%q)", name, i, af.ActionType)
		deps, guard := depsWithBlockingHTTPClient(af.Deps)
		handler, err := buildActionHandler(provider, name, i, af.ActionType, af.ConfigJSON, deps, fx.CanarySecret)
		if err != nil {
			return err
		}
		req := cloneActionRequest(af.SampleRequest)
		req.Execution = spi.ExecutionComplexOffload
		receipt, execErr := handler.Execute(context.Background(), req)
		if checkErr := checkReceiptCanary(receipt, fx.CanarySecret, scope); checkErr != nil {
			return checkErr
		}
		if leak := rejectCanary(execErr, fx.CanarySecret, scope+" Execute"); leak != nil {
			return leak
		}
		if attempts := guard.attempts.Load(); attempts > 0 {
			return fmt.Errorf("conformance: %s attempted %d HTTP request(s) before returning ErrNibRequired", scope, attempts)
		}
		if !errors.Is(execErr, spi.ErrNibRequired) {
			if execErr == nil {
				return fmt.Errorf("conformance: %s did not require nib: execution succeeded with status %q", scope, receipt.Status)
			}
			return fmt.Errorf("conformance: %s did not require nib: %s", scope, safeErrorText(execErr, fx.CanarySecret))
		}
		if receipt.Status == spi.ActionStatusSucceeded {
			return fmt.Errorf("conformance: %s returned ActionStatusSucceeded while requiring nib", scope)
		}
	}
	return nil
}

// CheckZeroSecretLeakage verifies the canary secret never appears in provider
// errors, poll cursors, or action receipts, including error-path fixtures.
func CheckZeroSecretLeakage(fx ProviderFixture) error {
	return withCanaryRedaction(fx, checkZeroSecretLeakage(fx))
}

func checkZeroSecretLeakage(fx ProviderFixture) error {
	if fx.CanarySecret == "" {
		return nil
	}
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	for i, pf := range fx.Pollers {
		if pf.Spec.SignalType != "" {
			if err := checkPollerLeakage(provider, name, fx.CanarySecret, i, pf.Spec, pf.Deps, false); err != nil {
				return err
			}
		}
		if pf.ErrorSpec != nil {
			if err := checkPollerLeakage(provider, name, fx.CanarySecret, i, *pf.ErrorSpec, pf.Deps, true); err != nil {
				return err
			}
		}
	}
	for i, af := range fx.Actions {
		if len(af.ConfigJSON) > 0 {
			if err := checkActionLeakage(provider, name, fx.CanarySecret, i, af, af.ConfigJSON, false); err != nil {
				return err
			}
		}
		if len(af.ErrorCfgJSON) > 0 {
			if err := checkActionLeakage(provider, name, fx.CanarySecret, i, af, af.ErrorCfgJSON, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckMalformedInputsFailClosed verifies providers fail closed on malformed
// cursors and remote references.
func CheckMalformedInputsFailClosed(fx ProviderFixture) error {
	return withCanaryRedaction(fx, checkMalformedInputsFailClosed(fx))
}

func checkMalformedInputsFailClosed(fx ProviderFixture) error {
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	for i, pf := range fx.Pollers {
		scope := fmt.Sprintf("provider %q poller fixture %d (%q)", name, i, pf.Spec.SignalType)
		poll, err := buildPoller(provider, name, i, pf.Spec, pf.Deps, fx.CanarySecret)
		if err != nil {
			return err
		}
		result, pollErr := poll(context.Background(), malformedCursor)
		if checkErr := checkPollResultCanary(result, fx.CanarySecret, scope); checkErr != nil {
			return checkErr
		}
		if leak := rejectCanary(pollErr, fx.CanarySecret, scope+" poll"); leak != nil {
			return leak
		}
		if pollErr == nil {
			return fmt.Errorf("conformance: %s accepted malformed cursor %q", scope, malformedCursor)
		}
	}
	for i, af := range fx.Actions {
		scope := fmt.Sprintf("provider %q action fixture %d (%q)", name, i, af.ActionType)
		handler, err := buildActionHandler(provider, name, i, af.ActionType, af.ConfigJSON, af.Deps, fx.CanarySecret)
		if err != nil {
			return err
		}
		receipt, reconcileErr := handler.Reconcile(context.Background(), "op-conformance", malformedRemoteRef)
		if checkErr := checkReceiptCanary(receipt, fx.CanarySecret, scope+" Reconcile"); checkErr != nil {
			return checkErr
		}
		if leak := rejectCanary(reconcileErr, fx.CanarySecret, scope+" Reconcile"); leak != nil {
			return leak
		}
		if receipt.Status == spi.ActionStatusSucceeded {
			return fmt.Errorf("conformance: %s returned ActionStatusSucceeded for malformed remote reference", scope)
		}
		if reconcileErr == nil && receipt.Status != spi.ActionStatusUnknown {
			return fmt.Errorf("conformance: %s did not fail closed on malformed remote reference: status %q", scope, receipt.Status)
		}
	}
	return nil
}

// CheckContextCancellation verifies providers propagate context cancellation
// promptly across poll, execute, and reconcile paths.
func CheckContextCancellation(fx ProviderFixture) error {
	return CheckContextCancellationWithBudget(fx, defaultCancellationPromptBudget)
}

// CheckContextCancellationWithBudget verifies prompt context cancellation
// using an explicit per-operation watchdog budget.
func CheckContextCancellationWithBudget(fx ProviderFixture, budget time.Duration) error {
	return withCanaryRedaction(fx, checkContextCancellation(fx, budget))
}

func checkContextCancellation(fx ProviderFixture, budget time.Duration) error {
	if budget <= 0 {
		return fmt.Errorf("conformance: cancellation prompt budget must be positive, got %s", budget)
	}
	provider, name, err := validatedProvider(fx.Provider)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	watchdog := cancellationWatchdog{budget: budget}
	for i, pf := range fx.Pollers {
		scope := fmt.Sprintf("provider %q poller fixture %d (%q)", name, i, pf.Spec.SignalType)
		poll, err := buildPoller(provider, name, i, pf.Spec, pf.Deps, fx.CanarySecret)
		if err != nil {
			return err
		}
		outcome, err := watchdog.run(scope+" poll", func() cancellationOutcome {
			result, pollErr := poll(ctx, "")
			return cancellationOutcome{pollResult: result, err: pollErr}
		})
		if err != nil {
			return err
		}
		if checkErr := checkPollResultCanary(outcome.pollResult, fx.CanarySecret, scope); checkErr != nil {
			return checkErr
		}
		if leak := rejectCanary(outcome.err, fx.CanarySecret, scope+" poll"); leak != nil {
			return leak
		}
		if !errors.Is(outcome.err, context.Canceled) {
			return describeCancellationFailure(scope+" poll", "context.Canceled", outcome.err, fx.CanarySecret)
		}
	}
	for i, af := range fx.Actions {
		scope := fmt.Sprintf("provider %q action fixture %d (%q)", name, i, af.ActionType)
		handler, err := buildActionHandler(provider, name, i, af.ActionType, af.ConfigJSON, af.Deps, fx.CanarySecret)
		if err != nil {
			return err
		}
		if err := runActionCancellation(watchdog, scope, "Execute", fx.CanarySecret, func() cancellationOutcome {
			receipt, execErr := handler.Execute(ctx, cloneActionRequest(af.SampleRequest))
			return cancellationOutcome{receipt: receipt, err: execErr}
		}); err != nil {
			return err
		}
		if err := runActionCancellation(watchdog, scope, "Reconcile", fx.CanarySecret, func() cancellationOutcome {
			receipt, reconcileErr := handler.Reconcile(ctx, "op-cancel", af.SampleRemoteRef)
			return cancellationOutcome{receipt: receipt, err: reconcileErr}
		}); err != nil {
			return err
		}
	}
	return nil
}

type cancellationOutcome struct {
	pollResult plugin.PollResult
	receipt    spi.ActionReceipt
	err        error
}

type cancellationWatchdog struct {
	budget time.Duration
}

func (w cancellationWatchdog) run(operation string, call func() cancellationOutcome) (cancellationOutcome, error) {
	done := make(chan cancellationOutcome, 1)
	go func() {
		done <- call()
	}()
	timer := time.NewTimer(w.budget)
	defer timer.Stop()
	select {
	case outcome := <-done:
		return outcome, nil
	case <-timer.C:
		return cancellationOutcome{}, fmt.Errorf("conformance: %s timed out after %s without returning promptly on context cancellation", operation, w.budget)
	}
}

func runActionCancellation(
	watchdog cancellationWatchdog,
	scope, operation, canary string,
	call func() cancellationOutcome,
) error {
	outcome, err := watchdog.run(scope+" "+operation, call)
	if err != nil {
		return err
	}
	if checkErr := checkReceiptCanary(outcome.receipt, canary, scope+" "+operation); checkErr != nil {
		return checkErr
	}
	if leak := rejectCanary(outcome.err, canary, scope+" "+operation); leak != nil {
		return leak
	}
	if !errors.Is(outcome.err, context.Canceled) {
		return describeCancellationFailure(scope+" "+operation, "context.Canceled", outcome.err, canary)
	}
	return nil
}

func describeCancellationFailure(scope, want string, err error, canary string) error {
	if err == nil {
		return fmt.Errorf("conformance: %s did not return %s: got nil", scope, want)
	}
	return fmt.Errorf("conformance: %s did not return %s: %s", scope, want, safeErrorText(err, canary))
}

type schemaIdentity struct {
	kind     plugin.BlockKind
	typeName string
}

func validatedProvider(provider plugin.Provider) (plugin.Provider, string, error) {
	if isNilProvider(provider) {
		return nil, "", errors.New("conformance: provider must not be nil")
	}
	name := provider.Name()
	if name == "" || name != strings.TrimSpace(name) {
		return nil, "", fmt.Errorf("conformance: invalid provider name %q", name)
	}
	return provider, name, nil
}

func isNilProvider(provider plugin.Provider) bool {
	if provider == nil {
		return true
	}
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func validateSchema(providerName string, schema plugin.BlockSchema, allowComplexOffload bool) error {
	if err := schema.Validate(); err != nil {
		return fmt.Errorf("conformance: provider %q schema %q invalid: %w", providerName, schema.TypeName, err)
	}
	if schema.Provider != providerName {
		return fmt.Errorf("conformance: provider %q declared schema %q for provider %q", providerName, schema.TypeName, schema.Provider)
	}
	if !allowComplexOffload && schema.Execution != spi.ExecutionPureNetworkIO {
		return fmt.Errorf("conformance: provider %q schema %q uses execution %q without AllowComplexOffload", providerName, schema.TypeName, schema.Execution)
	}
	return nil
}

func checkSchemaRegistration(provider plugin.Provider, canary string) error {
	registry := plugin.NewRegistry()
	if err := registry.Register(provider); err != nil {
		if leak := rejectCanary(err, canary, fmt.Sprintf("provider %q registry registration", provider.Name())); leak != nil {
			return leak
		}
		return fmt.Errorf("conformance: provider %q registry registration failed: %s", provider.Name(), safeErrorText(err, canary))
	}
	if err := registry.RegisterSchemas(lang.NewSchemaRegistry()); err != nil {
		if leak := rejectCanary(err, canary, fmt.Sprintf("provider %q schema registration", provider.Name())); leak != nil {
			return leak
		}
		return fmt.Errorf("conformance: provider %q schema registration failed: %s", provider.Name(), safeErrorText(err, canary))
	}
	return nil
}

func checkPrimitiveCoverage(
	providerName string,
	signals, reflexes map[string]struct{},
	fx ProviderFixture,
) error {
	pollerTypes := make(map[string]struct{}, len(fx.Pollers))
	for i, pf := range fx.Pollers {
		if pf.Spec.Provider != providerName {
			return fmt.Errorf("conformance: poller fixture %d (%q) provider %q does not match %q", i, pf.Spec.SignalType, pf.Spec.Provider, providerName)
		}
		if _, ok := signals[pf.Spec.SignalType]; !ok {
			return fmt.Errorf("conformance: poller fixture %d (%q) has no matching KindSignal schema", i, pf.Spec.SignalType)
		}
		pollerTypes[pf.Spec.SignalType] = struct{}{}
	}
	signalTypes := sortedKeys(signals)
	for _, signalType := range signalTypes {
		if _, ok := pollerTypes[signalType]; !ok {
			return fmt.Errorf("conformance: provider %q missing poller fixture for signal %q", providerName, signalType)
		}
	}
	actionTypes := make(map[string]struct{}, len(fx.Actions))
	for i, af := range fx.Actions {
		if _, ok := reflexes[af.ActionType]; !ok {
			return fmt.Errorf("conformance: action fixture %d (%q) has no matching KindReflex schema", i, af.ActionType)
		}
		actionTypes[af.ActionType] = struct{}{}
	}
	reflexTypes := sortedKeys(reflexes)
	for _, reflexType := range reflexTypes {
		if _, ok := actionTypes[reflexType]; !ok {
			return fmt.Errorf("conformance: provider %q missing action fixture for reflex %q", providerName, reflexType)
		}
	}
	return nil
}

func checkPollerLeakage(
	provider plugin.Provider,
	providerName, canary string,
	index int,
	spec spi.CollectorSpec,
	deps plugin.ProviderDeps,
	requireError bool,
) error {
	scope := fmt.Sprintf("provider %q poller fixture %d (%q)", providerName, index, spec.SignalType)
	poll, err := buildPoller(provider, providerName, index, spec, deps, canary)
	if err != nil {
		return err
	}
	result, err := poll(context.Background(), "")
	if checkErr := checkPollResultCanary(result, canary, scope); checkErr != nil {
		return checkErr
	}
	if leak := rejectCanary(err, canary, scope+" poll"); leak != nil {
		return leak
	}
	if requireError && err == nil {
		return fmt.Errorf("conformance: %s error fixture unexpectedly succeeded", scope)
	}
	return nil
}

func checkActionLeakage(
	provider plugin.Provider,
	providerName, canary string,
	index int,
	af ActionFixture,
	cfgJSON []byte,
	requireFailure bool,
) error {
	scope := fmt.Sprintf("provider %q action fixture %d (%q)", providerName, index, af.ActionType)
	handler, err := buildActionHandler(provider, providerName, index, af.ActionType, cfgJSON, af.Deps, canary)
	if err != nil {
		return err
	}
	receipt, err := handler.Execute(context.Background(), cloneActionRequest(af.SampleRequest))
	if checkErr := checkReceiptCanary(receipt, canary, scope); checkErr != nil {
		return checkErr
	}
	if leak := rejectCanary(err, canary, scope+" Execute"); leak != nil {
		return leak
	}
	if requireFailure && err == nil && receipt.Status == spi.ActionStatusSucceeded {
		return fmt.Errorf("conformance: %s error fixture unexpectedly succeeded", scope)
	}
	return nil
}

func buildPoller(
	provider plugin.Provider,
	providerName string,
	index int,
	spec spi.CollectorSpec,
	deps plugin.ProviderDeps,
	canary string,
) (plugin.PollFunc, error) {
	scope := fmt.Sprintf("provider %q poller fixture %d (%q)", providerName, index, spec.SignalType)
	poll, err := provider.NewPoller(cloneCollectorSpec(spec), deps)
	if err != nil {
		if leak := rejectCanary(err, canary, scope+" construction"); leak != nil {
			return nil, leak
		}
		return nil, fmt.Errorf("conformance: %s construction failed: %s", scope, safeErrorText(err, canary))
	}
	if poll == nil {
		return nil, fmt.Errorf("conformance: %s construction returned nil poller", scope)
	}
	return poll, nil
}

func buildActionHandler(
	provider plugin.Provider,
	providerName string,
	index int,
	actionType string,
	cfgJSON []byte,
	deps plugin.ProviderDeps,
	canary string,
) (plugin.ActionHandler, error) {
	scope := fmt.Sprintf("provider %q action fixture %d (%q)", providerName, index, actionType)
	handler, err := provider.NewActionHandler(actionType, cloneBytes(cfgJSON), deps)
	if err != nil {
		if leak := rejectCanary(err, canary, scope+" construction"); leak != nil {
			return nil, leak
		}
		return nil, fmt.Errorf("conformance: %s construction failed: %s", scope, safeErrorText(err, canary))
	}
	if handler == nil {
		return nil, fmt.Errorf("conformance: %s construction returned nil handler", scope)
	}
	return handler, nil
}

type blockingRoundTripper struct {
	attempts atomic.Int64
}

func (t *blockingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	t.attempts.Add(1)
	if req == nil || req.URL == nil {
		return nil, errors.New("conformance: blocked HTTP request without URL")
	}
	return nil, fmt.Errorf("conformance: blocked %s %s during local execution probe", req.Method, req.URL.Redacted())
}

func depsWithBlockingHTTPClient(deps plugin.ProviderDeps) (plugin.ProviderDeps, *blockingRoundTripper) {
	guard := &blockingRoundTripper{}
	deps.HTTPClient = &http.Client{Transport: guard}
	return deps, guard
}

func unknownPrimitiveTypes(providerName string, schemas []plugin.BlockSchema) []string {
	declared := make(map[string]struct{}, len(schemas))
	for _, schema := range schemas {
		declared[schema.TypeName] = struct{}{}
	}
	types := []string{unknownConformanceType}
	base := providerName + unknownConformanceTypeSuffix
	candidate := base
	for attempt := 0; ; attempt++ {
		if _, exists := declared[candidate]; !exists {
			break
		}
		candidate = fmt.Sprintf("%s_%d", base, attempt)
	}
	return append(types, candidate)
}

func withCanaryRedaction(fx ProviderFixture, err error) error {
	if err == nil || fx.CanarySecret == "" {
		return err
	}
	if !strings.Contains(err.Error(), fx.CanarySecret) {
		return err
	}
	return errors.New(redactCanary(err.Error(), fx.CanarySecret))
}

func rejectCanary(err error, canary, scope string) error {
	if err == nil || canary == "" || !strings.Contains(err.Error(), canary) {
		return nil
	}
	return fmt.Errorf("conformance: %s leaked canary secret in error", scope)
}

func checkReceiptCanary(receipt spi.ActionReceipt, canary, scope string) error {
	if canary == "" {
		return nil
	}
	if strings.Contains(receipt.ErrorMessage, canary) {
		return fmt.Errorf("conformance: %s leaked canary secret in receipt error message", scope)
	}
	if strings.Contains(receipt.RemoteRef, canary) {
		return fmt.Errorf("conformance: %s leaked canary secret in receipt remote reference", scope)
	}
	if strings.Contains(receipt.OperationID, canary) {
		return fmt.Errorf("conformance: %s leaked canary secret in receipt operation ID", scope)
	}
	if strings.Contains(string(receipt.Status), canary) {
		return fmt.Errorf("conformance: %s leaked canary secret in receipt status", scope)
	}
	return nil
}

func checkPollResultCanary(result plugin.PollResult, canary, scope string) error {
	if canary != "" && strings.Contains(result.NextCursor, canary) {
		return fmt.Errorf("conformance: %s leaked canary secret in cursor", scope)
	}
	return nil
}

func safeErrorText(err error, canary string) string {
	if err == nil {
		return ""
	}
	return redactCanary(err.Error(), canary)
}

func redactCanary(text, canary string) string {
	if canary == "" {
		return text
	}
	return strings.ReplaceAll(text, canary, "[REDACTED]")
}

func cloneCollectorSpec(spec spi.CollectorSpec) spi.CollectorSpec {
	spec.ConfigJSON = cloneBytes(spec.ConfigJSON)
	return spec
}

func cloneActionRequest(req spi.ActionRequest) spi.ActionRequest {
	req.PayloadJSON = cloneBytes(req.PayloadJSON)
	return req
}

func cloneBytes(data []byte) []byte {
	if data == nil {
		return nil
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out
}

func sortedKeys(values map[string]struct{}) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
