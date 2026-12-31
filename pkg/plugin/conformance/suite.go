// Package conformance contains the shared provider contract suite. The checks
// are intentionally pending until the next implementation worker.
package conformance

import (
	"testing"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

// PollerFixture describes one signal implementation and its dependencies.
type PollerFixture struct {
	Spec      plugin.CollectorSpec
	Deps      plugin.ProviderDeps
	ErrorSpec *plugin.CollectorSpec
}

// ActionFixture describes one action implementation and its dependencies.
type ActionFixture struct {
	ActionType      string
	ConfigJSON      []byte
	ErrorCfgJSON    []byte
	Deps            plugin.ProviderDeps
	SampleRequest   plugin.ActionRequest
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
	for _, name := range []string{
		"MetadataAndSchemas",
		"UnknownTypeRejection",
		"RequireLocalSafeFailClosed",
		"ZeroSecretLeakage",
		"MalformedInputsFailClosed",
		"ContextCancellation",
	} {
		t.Run(name, func(t *testing.T) {
			t.Skip("pending implementation in next worker")
		})
	}
}

// The pure checker entrypoints are kept available for negative-control tests.
// Their implementations are pending with the shared suite.
func checkMetadataAndSchemas(fx ProviderFixture) error         { return nil }
func checkUnknownTypeRejection(fx ProviderFixture) error       { return nil }
func checkRequireLocalSafeFailClosed(fx ProviderFixture) error { return nil }
func checkZeroSecretLeakage(fx ProviderFixture) error          { return nil }
func checkMalformedInputsFailClosed(fx ProviderFixture) error  { return nil }
func checkContextCancellation(fx ProviderFixture) error        { return nil }
