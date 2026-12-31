package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	gate "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflex "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	domain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeout "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const (
	ops          = "ops-unit"
	mergeAddr    = "reflex.fixture_merge.merge"
	triagePath   = "/api/v1/actions/triage"
	topologyPath = "/api/v1/units/ops-unit/topology"
	revokePath   = "/api/v1/units/ops-unit/revoke"
	auditKey     = "nerv:reflex:triage"
	cooldownKey  = "nerv:reflex:cooldown"
)

type observeCollector struct{}

func (observeCollector) Start(context.Context, spi.CollectorSpec, spi.EventSink) error { return nil }
func (observeCollector) Stop(context.Context, string) error                            { return nil }
func (observeCollector) Kind() string                                                  { return "test" }

type observeRunner struct {
	calls         []spi.ActionRequest
	status        spi.ActionStatus
	beforeExecute func()
}

func (r *observeRunner) Execute(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	r.calls = append(r.calls, req)
	if r.beforeExecute != nil {
		r.beforeExecute()
	}
	return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: r.status, ObservedAt: observeNow()}, nil
}
func (*observeRunner) Reconcile(_ context.Context, id, _ string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: id, Status: spi.ActionStatusUnknown}, nil
}
func (*observeRunner) Kind() string { return "local" }
func observeNow() time.Time         { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

// Track audit Set calls as well as reading committed state, so a transient
// write followed by rollback cannot look like a clean rejection.
type observeAuditStore struct {
	*store.MemStore
	writes atomic.Int64
}
type observeAuditManager struct {
	actorrt.StateManager
	writes *atomic.Int64
}

func (s *observeAuditStore) StateManager(kind, id string) (actorrt.StateManager, error) {
	m, err := s.MemStore.StateManager(kind, id)
	if kind == "reflex_triage" && err == nil {
		return observeAuditManager{StateManager: m, writes: &s.writes}, nil
	}
	return m, err
}
func (m observeAuditManager) Set(ctx context.Context, key string, value any) error {
	m.writes.Add(1)
	return m.StateManager.Set(ctx, key, value)
}

type observeFixture struct {
	audit   *observeAuditStore
	st      *store.MemStore
	e       *engine.Engine
	runner  *observeRunner
	h       http.Handler
	elapsed atomic.Int64
}

func observeOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func newObserveFixture(t *testing.T) *observeFixture {
	t.Helper()
	st := store.NewMemStore()
	t.Cleanup(func() { _ = st.Close() })
	f := &observeFixture{st: st, runner: &observeRunner{status: spi.ActionStatusSucceeded}, audit: &observeAuditStore{MemStore: st}}
	e, err := engine.NewEngine(engine.EngineConfig{Store: f.audit, Collectors: observeCollector{}, Runner: f.runner, Now: f.now})
	observeOK(t, err)
	t.Cleanup(func() { observeOK(t, e.Stop(context.Background())) })
	mux := http.NewServeMux()
	server.NewObserveHandler(server.ObserveHandlerConfig{Store: f.audit, Observer: e}).RegisterObserveRoutes(mux)
	putDir(t, st, "/ops", store.VisibilityPublic, false)
	putDir(t, st, "/ops/ci", store.VisibilityPublic, false)
	putGrant(t, st, "/ops/ci", store.PrincipalUser, "operator", store.RoleOperator)
	putGrant(t, st, "/ops/ci", store.PrincipalUser, "viewer", store.RoleViewer)
	var cfg server.AuthConfig
	for _, id := range []string{"operator", "viewer", "stranger"} {
		cfg.Tokens = append(cfg.Tokens, server.TokenEntry{Token: id, Principal: authz.Principal{Type: store.PrincipalUser, ID: id}})
	}
	f.e, f.h = e, server.AuthMiddleware(cfg)(mux)
	f.load(t, ops, "/ops/ci", store.VisibilityPublic, true)
	return f
}
func (f *observeFixture) now() time.Time {
	return observeNow().Add(time.Duration(f.elapsed.Load()))
}

func (f *observeFixture) load(t *testing.T, id, dir string, vis store.Visibility, retireOnSuccess bool) *lang.CompiledPlan {
	t.Helper()
	putUnit(t, f.st, id, dir, vis, store.UnitStatusActive)
	plan, path := compileObservePlan(t, retireOnSuccess)
	observeOK(t, f.e.LoadUnit(t.Context(), id, path, plan))
	if u := f.unit(t, id); u.Status != store.UnitStatusActive || u.DirPath != dir || u.Visibility != vis {
		t.Fatalf("bad loaded unit: %+v", u)
	}
	return plan
}
func (f *observeFixture) unit(t *testing.T, id string) store.UnitRecord {
	t.Helper()
	u, found, err := f.st.GetUnit(t.Context(), id)
	observeOK(t, err)
	if !found {
		t.Fatalf("unit %q absent", id)
	}
	return u
}

const observeSource = `
signal "fixture_status" "pr" {}
signal "fixture_status" "review" {}

gate "pr" {
  key_by = string
  on "ci" {
    from = signal.fixture_status.pr
    key  = self.event.id
  }
  on "review" {
    from = signal.fixture_status.review
    key  = self.event.id
  }
  merge {
    ci     = latest_by_revision(on.ci.rev, on.ci.status)
    review = latest_by_revision(on.review.rev, on.review.status)
  }
  derived {
    active = ci == "waiting"
  }
}

timeout "sla" {
  while = gate.pr.active
  after = "1h"
}

reflex "fixture_merge" "merge" {
  on       = signal.fixture_status.pr
  when     = self.event.status == "ready"
  cooldown = "5m"
}

nerv {
  retire "merged" {
    on   = reflex.fixture_merge.merge.succeeded
    when = %t
  }
}
`

func compileObservePlan(t *testing.T, retireOnSuccess bool) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "observe.nerv.hcl")
	observeOK(t, os.WriteFile(path, []byte(fmt.Sprintf(observeSource, retireOnSuccess)), 0o600))
	reg := lang.NewSchemaRegistry()
	observeOK(t, reg.Register(lang.BlockSchema{Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String}}))
	observeOK(t, reg.Register(lang.BlockSchema{Kind: lang.KindReflex, Provider: "fixture", TypeName: "fixture_merge", Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyNonReplayable}))
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile observation fixture: %v; %v", err, diags)
	}
	return plan, path
}

func actorKeyFor(unit, addr, key string) string {
	return fmt.Sprintf("%d:%s|%d:%s|%s", len(unit), unit, len(addr), addr, key)
}
func observeManager(t *testing.T, st store.Store, kind, id string) actorrt.StateManager {
	t.Helper()
	m, err := st.StateManager(kind, id)
	observeOK(t, err)
	return m
}
func observeRead[T any](t *testing.T, st store.Store, kind, id, key string) T {
	t.Helper()
	var v T
	observeOK(t, observeManager(t, st, kind, id).Get(t.Context(), key, &v))
	return v
}
func observeSave(t *testing.T, st store.Store, kind, id, key string, v any) {
	t.Helper()
	m := observeManager(t, st, kind, id)
	observeOK(t, m.Set(t.Context(), key, v))
	observeOK(t, m.Save(t.Context()))
}

type observeEnvelope = actorrt.PersistedEnvelope[reflex.ReflexControl, struct{}]

func seedObserveAction(t *testing.T, st store.Store, unit, key string, phase domain.ReflexPhase, domainRevoked, controlRevoked bool, execution spi.ExecutionClass) string {
	t.Helper()
	// Unlike gate and cooldown actors, reflex actors are keyed per trigger.
	id := actorKeyFor(unit, mergeAddr, key+"|signal:event-1")
	now := observeNow()
	rec, found, err := st.GetUnit(t.Context(), unit)
	observeOK(t, err)
	if !found {
		t.Fatalf("reflex fixture unit %q missing", unit)
	}
	causal := protocol.CausalEnvelope{ResourceKey: key, EventID: "event-1", OperationID: "op-42", PlanRevision: rec.PlanRevision, SnapshotRevision: 1, AuthzEpoch: rec.AuthzEpoch}
	spec := spi.ActionRequest{Causal: causal, Provider: "fixture", ActionType: "fixture_merge", Idempotency: spi.IdempotencyNonReplayable, Execution: execution, Timeout: time.Second, PayloadJSON: []byte(`{"pr":42}`)}
	observeOK(t, spec.Validate())
	persisted := reflex.PersistedReflexDomain{State: domain.ReflexState{Phase: phase, OperationID: causal.OperationID, Mode: domain.ModeNonReplayable, Causal: causal, Revoked: domainRevoked, Attempt: 1, UpdatedAt: &now}, ActionSpec: spec}
	if phase == domain.PhaseSucceeded {
		persisted.State.LastSucceededAt = &now
	}
	env := observeEnvelope{Control: reflex.ReflexControl{Phase: actors.ReflexPhase(phase), Mode: reflex.ReflexModeNonReplayable, Revoked: controlRevoked}, NextOutboxSeq: 7}
	m := observeManager(t, st, "reflex", id)
	observeOK(t, m.Set(t.Context(), reflex.KeyReflexDomainState, persisted))
	observeOK(t, m.Set(t.Context(), actorrt.KeyActorEnvelope, env))
	observeOK(t, m.Save(t.Context()))
	if got := observeRead[reflex.PersistedReflexDomain](t, st, "reflex", id, reflex.KeyReflexDomainState); !reflect.DeepEqual(got, persisted) {
		t.Fatalf("reflex fixture did not round-trip: %+v", got)
	}
	if got := observeRead[observeEnvelope](t, st, "reflex", id, actorrt.KeyActorEnvelope); !reflect.DeepEqual(got, env) {
		t.Fatalf("control fixture did not round-trip: %+v", got)
	}
	return id
}
func (f *observeFixture) request(t *testing.T, user, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return serve(t, f.h, method, path, body, map[string]string{"Authorization": "Bearer " + user, "Content-Type": "application/json"})
}
func (f *observeFixture) get(t *testing.T, path string) *httptest.ResponseRecorder {
	return f.request(t, "operator", "GET", path, "")
}
func (f *observeFixture) post(t *testing.T, path, body string) *httptest.ResponseRecorder {
	return f.request(t, "operator", "POST", path, body)
}
func triageBody(unit, confirm, decision, reason string) string {
	return fmt.Sprintf(`{"unit_id":%q,"reflex_addr":%q,"resource_key":"PR#42","operation_id":"op-42","confirm_operation_id":%q,"decision":%q,"reason":%q}`, unit, mergeAddr, confirm, decision, reason)
}
func revokeBody(id string) string {
	return fmt.Sprintf(`{"confirm_unit_id":%q,"reason":"stop now"}`, id)
}

func observeStatus(t *testing.T, rr *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rr.Code != want {
		t.Fatalf("got %d %s, want %d", rr.Code, rr.Body, want)
	}
	if code := map[int]string{400: "invalid_argument", 403: "forbidden", 404: "not_found", 409: "conflict"}[want]; code != "" && decodeErrorEnvelope(t, rr).Error.Code != code {
		t.Fatalf("expected %s: %s", code, rr.Body)
	}
}
func observeDecode[T any](t *testing.T, rr *httptest.ResponseRecorder) T {
	t.Helper()
	observeStatus(t, rr, 200)
	var v T
	observeOK(t, json.Unmarshal(rr.Body.Bytes(), &v))
	return v
}
func TestObserveRuntimeObserverContract(t *testing.T) {
	t.Parallel()
	f := newObserveFixture(t)
	snap, err := f.e.SnapshotUnit(t.Context(), ops)
	observeOK(t, err)
	if snap.UnitID != ops || snap.Status != store.UnitStatusActive || len(snap.Nodes) == 0 {
		t.Fatalf("loaded snapshot: %+v", snap)
	}
	if len(snap.SourceFiles) != 1 || snap.SourceFiles[0].Name != "observe.nerv.hcl" || snap.SourceFiles[0].Content != fmt.Sprintf(observeSource, true) {
		t.Fatalf("snapshot did not include the loaded source file: %+v", snap.SourceFiles)
	}
	if _, err = f.e.SnapshotUnit(t.Context(), "missing"); !errors.Is(err, engine.ErrUnitNotFound) {
		t.Fatalf("missing unit: %v", err)
	}
}
func TestObserveHandlerValidationUsesRecorder(t *testing.T) {
	t.Parallel()
	f := newObserveFixture(t)
	for _, tc := range []struct{ name, path, body string }{
		{"limit_above_max", "/api/v1/overview?limit=201", ""},
		{"nonnumeric_limit", "/api/v1/overview?limit=abc", ""},
		{"invalid_dir", "/api/v1/overview?dir=/ops/../sec", ""},
		{"unknown_status", "/api/v1/actions?status=anything", ""},
		{"missing_fields", triagePath, `{"unit_id":"ops-unit"}`},
		{"unknown_decision", triagePath, triageBody(ops, "op-42", "bogus", "retry")},
		{"oversized_triage", triagePath, strings.Repeat(" ", 64<<10) + triageBody(ops, "op-42", "abort", "stop")},
		{"oversized_revoke", revokePath, strings.Repeat(" ", 64<<10) + revokeBody(ops)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := "GET"
			if tc.body != "" {
				method = "POST"
			}
			before := f.unit(t, ops)
			rr := f.request(t, "operator", method, tc.path, tc.body)
			assertNoObserveEffects(t, f)
			if after := f.unit(t, ops); !reflect.DeepEqual(after, before) {
				t.Fatalf("invalid request changed unit: %+v", after)
			}
			observeStatus(t, rr, 400)
		})
	}
}
func TestServerObserveTriage_Adversarial(t *testing.T) {
	// Probe 1: VisibilityAndZeroLeakage checks clipped KPIs, viewer denial and generic 404 bytes.
	// Probe 2: TopologyAndCooldown compares aggregated, x-ray and action views with persisted state.
	// Probe 3: TriageSafetyGates checks both revocation flags, archive, offload, audit and execution.
	// Probe 3b: ConcurrentTriageSingleFlight checks per-actor serialization without Engine fields.
	// Probe 4: RevokeLifecycle verifies confirmation, durable archive and replay conflict.
	// Probe 5: BoundaryAndAssembly checks imports, source ownership and the production route registration seam.
	t.Parallel()
	t.Run("VisibilityAndZeroLeakage", testObserveVisibility)
	t.Run("TopologyAndCooldown", testObserveTopology)
	t.Run("TriageSafetyGates", testObserveTriage)
	t.Run("ConcurrentTriageSingleFlight", testObserveConcurrentTriage)
	t.Run("RevokeLifecycle", testObserveRevoke)
	t.Run("BoundaryAndAssembly", testObserveBoundary)
}

func ingestObserveEvent(t *testing.T, f *observeFixture, unit, signal, key, status string, rev int) {
	t.Helper()
	id := fmt.Sprintf("%s-%s-%s-%d", unit, signal, key, rev)
	observeOK(t, f.e.IngestEvent(t.Context(), unit, protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, ObservedAt: f.now(), SignalType: "fixture_status", SignalName: signal, ResourceKey: key,
		Payload: []byte(fmt.Sprintf(`{"id":%q,"rev":%d,"status":%q}`, key, rev, status)),
	}))
}

func testObserveVisibility(t *testing.T) {
	f := newObserveFixture(t)
	const private = "sec-unit"
	putDir(t, f.st, "/sec", store.VisibilityPublic, false)
	putDir(t, f.st, "/sec/vault", store.VisibilityPrivate, true)
	f.load(t, private, "/sec/vault", store.VisibilityPrivate, true)
	// Reuse the raw resource key to expose unit scoping bugs. Give only the private
	// unit an expired timeout and active cooldown so both zero counts detect leaks.
	for _, id := range []string{ops, private} {
		ingestObserveEvent(t, f, id, "pr", "PR#42", "waiting", 1)
		gateState := observeRead[gate.GateState](t, f.st, "gate", actorKeyFor(id, "gate.pr", "PR#42"), gategen.KeyGateDomainState)
		timer := observeRead[timeout.TimeoutState](t, f.st, "timeout", actorKeyFor(id, "timeout.sla", "PR#42"), timeoutgen.KeyTimeoutDomainState)
		if len(gateState.Slots) != 1 || timer.Phase != timeout.PhaseArmed {
			t.Fatalf("%s has no partial gate and armed timeout: %+v %+v", id, gateState, timer)
		}
		seedObserveAction(t, f.st, id, "PR#42", domain.PhaseUnknown, false, false, spi.ExecutionPureNetworkIO)
	}
	privateTimer := timeout.TimeoutState{Phase: timeout.PhaseExpired, Generation: 1, FireCount: 1, After: time.Hour, AuthzEpoch: 1}
	observeSave(t, f.st, "timeout", actorKeyFor(private, "timeout.sla", "PR#secret"), timeoutgen.KeyTimeoutDomainState, privateTimer)
	seedObserveAction(t, f.st, private, "PR#secret", domain.PhaseSucceeded, false, false, spi.ExecutionPureNetworkIO)
	observeSave(t, f.st, "reflex_cooldown", actorKeyFor(private, mergeAddr, "PR#secret"), cooldownKey, observeCooldownRecord{
		LastSucceededAt: observeNow(), UpdatedAt: observeNow(),
	})
	t.Run("overview", func(t *testing.T) { assertClippedOverview(t, f.request(t, "stranger", "GET", "/api/v1/overview", "")) })
	for _, route := range []string{"topology", "actions", "triage", "revoke"} {
		t.Run(route, func(t *testing.T) {
			forbidden := requestObserveDirect(t, f, "stranger", route, private)
			missing := requestObserveDirect(t, f, "stranger", route, "nonexistent")
			assertNoObserveEffects(t, f)
			if u := f.unit(t, private); u.Status != store.UnitStatusActive {
				t.Fatalf("unauthorized request changed private unit: %+v", u)
			}
			if !bytes.Equal(forbidden.Body.Bytes(), missing.Body.Bytes()) || forbidden.Code != missing.Code {
				t.Fatalf("private [%d %s] differs from nonexistent [%d %s]", forbidden.Code, forbidden.Body, missing.Code, missing.Body)
			}
			observeStatus(t, forbidden, http.StatusNotFound)
			generic := httptest.NewRecorder()
			server.WriteNotFound(generic)
			if !bytes.Equal(forbidden.Body.Bytes(), generic.Body.Bytes()) {
				t.Fatalf("non-generic not found: %s", forbidden.Body)
			}
		})
	}
	for _, route := range []string{"triage", "revoke"} {
		t.Run("viewer_"+route, func(t *testing.T) {
			rr := requestObserveDirect(t, f, "viewer", route, ops)
			assertNoObserveEffects(t, f)
			if got := f.unit(t, ops); got.Status != store.UnitStatusActive {
				t.Fatalf("viewer changed unit: %+v", got)
			}
			observeStatus(t, rr, http.StatusForbidden)
		})
	}
}

func requestObserveDirect(t *testing.T, f *observeFixture, user, route, id string) *httptest.ResponseRecorder {
	t.Helper()
	switch route {
	case "topology":
		return f.request(t, user, "GET", "/api/v1/units/"+id+"/topology", "")
	case "actions":
		return f.request(t, user, "GET", "/api/v1/actions?unit_id="+id, "")
	case "triage":
		return f.request(t, user, "POST", triagePath, triageBody(id, "op-42", "abort", "confirm stop"))
	case "revoke":
		return f.request(t, user, "POST", "/api/v1/units/"+id+"/revoke", revokeBody(id))
	default:
		t.Fatalf("undeclared probe route %q", route)
		return nil
	}
}

type observeKPIs struct {
	ActiveUnits *int `json:"active_units"`
	InFlight    *int `json:"in_flight_instances"`
	Pending     *int `json:"pending_triage_actions"`
	Cooldowns   *int `json:"active_cooldowns"`
	Expired     *int `json:"expired_timeouts"`
}

func assertClippedOverview(t *testing.T, rr *httptest.ResponseRecorder) {
	t.Helper()
	got := observeDecode[struct {
		observeKPIs
		KPIs     *observeKPIs `json:"kpis"`
		InFlight []struct {
			UnitID      string `json:"unit_id"`
			DirPath     string `json:"dir_path"`
			ResourceKey string `json:"resource_key"`
			Urgency     int    `json:"urgency_rank"`
			CanOperate  *bool  `json:"can_operate"`
		} `json:"in_flight"`
	}](t, rr)
	// The blueprint freezes the counter names, without specifying an enclosing object.
	k := got.observeKPIs
	if got.KPIs != nil {
		k = *got.KPIs
	}
	for _, c := range []struct {
		name string
		got  *int
		want int
	}{
		{"active_units", k.ActiveUnits, 1}, {"in_flight_instances", k.InFlight, 1}, {"pending_triage_actions", k.Pending, 1}, {"active_cooldowns", k.Cooldowns, 0}, {"expired_timeouts", k.Expired, 0},
	} {
		if c.got == nil || *c.got != c.want {
			t.Errorf("%s should equal %d: %s", c.name, c.want, rr.Body)
		}
	}
	if len(got.InFlight) != 1 {
		t.Fatalf("expected only one radar row: %s", rr.Body)
	}
	row := got.InFlight[0]
	if row.UnitID != ops || row.DirPath != "/ops/ci" || row.ResourceKey != "PR#42" || row.Urgency != 6 || row.CanOperate == nil || *row.CanOperate || strings.Contains(rr.Body.String(), "sec-unit") || strings.Contains(rr.Body.String(), "/sec/vault") {
		t.Fatalf("incorrectly clipped radar: %s", rr.Body)
	}
}

type observeGraph struct {
	Mode      string                    `json:"mode"`
	Nodes     []engine.TopologyNode     `json:"nodes"`
	Edges     []engine.TopologyEdge     `json:"edges"`
	Instances []engine.InstanceSnapshot `json:"instances"`
	XRay      *engine.InstanceSnapshot  `json:"xray"`
}

func testObserveTopology(t *testing.T) {
	f := newObserveFixture(t)
	// Succeed without triggering the retire edge in this telemetry scenario.
	// Triage uses the same graph with the retire rule enabled.
	const unit = "topology-unit"
	const path = "/api/v1/units/topology-unit/topology"
	plan := f.load(t, unit, "/ops/ci", store.VisibilityPublic, false)
	ingestObserveEvent(t, f, unit, "pr", "PR#42", "partial", 1)
	ingestObserveEvent(t, f, unit, "review", "PR#43", "approved", 1)
	ingestObserveEvent(t, f, unit, "pr", "PR#43", "ready", 1)
	f.elapsed.Store(int64(time.Minute))
	ingestObserveEvent(t, f, unit, "pr", "PR#43", "ready", 2)
	assertObserveCooldownFixture(t, f, unit)
	aggregate := f.get(t, path)
	xray := f.get(t, path+"?instance=PR%2342")
	missing := f.get(t, path+"?instance=PR%23999")
	actions := f.get(t, "/api/v1/actions?status=cooldown")
	t.Run("aggregated", func(t *testing.T) {
		graph := observeDecode[observeGraph](t, aggregate)
		if graph.Mode != "aggregated" || len(graph.Instances) != 2 {
			t.Fatalf("aggregated graph: %s", aggregate.Body)
		}
		assertObserveGraph(t, graph, plan)
		byKey := map[string]engine.InstanceSnapshot{}
		for _, row := range graph.Instances {
			byKey[row.ResourceKey] = row
		}
		assertObservePartial(t, byKey["PR#42"])
		row := byKey["PR#43"]
		if row.UrgencyRank != 3 || row.ReflexState.CooldownRemainingMS != (4*time.Minute).Milliseconds() || row.ReflexState.SuppressedCooldownCount != 1 {
			t.Fatalf("wrong cooldown row: %+v", row)
		}
	})
	t.Run("xray", func(t *testing.T) {
		graph := observeDecode[observeGraph](t, xray)
		if graph.Mode != "xray" || graph.XRay == nil {
			t.Fatalf("no x-ray: %s", xray.Body)
		}
		assertObserveGraph(t, graph, plan)
		assertObservePartial(t, *graph.XRay)
	})
	t.Run("missing_instance", func(t *testing.T) { observeStatus(t, missing, http.StatusNotFound) })
	t.Run("cooldown_filter", func(t *testing.T) {
		observeStatus(t, actions, http.StatusOK)
		var rows []engine.ActionSnapshot
		if bytes.HasPrefix(bytes.TrimSpace(actions.Body.Bytes()), []byte("[")) {
			observeOK(t, json.Unmarshal(actions.Body.Bytes(), &rows))
		} else {
			rows = observeDecode[struct {
				Actions []engine.ActionSnapshot `json:"actions"`
			}](t, actions).Actions
		}
		if len(rows) != 1 {
			t.Fatalf("cooldown filter expected one action, got %s", actions.Body)
		}
		row := rows[0]
		if row.UnitID != unit || row.ReflexAddr != mergeAddr || row.ResourceKey != "PR#43" || row.EffectiveStatus != "cooldown" || row.CooldownRemainingMS != (4*time.Minute).Milliseconds() || row.SuppressedCooldownCount != 1 {
			t.Fatalf("cooldown action: %+v", row)
		}
	})
}

// This matches the existing runtime's durable cooldown representation, independent
// of the new observation projection and its JSON wire tags.
type observeCooldownRecord struct {
	LastSucceededAt time.Time
	SuppressedCount uint64
	UpdatedAt       time.Time
}

func assertObserveCooldownFixture(t *testing.T, f *observeFixture, unit string) {
	t.Helper()
	partial := observeRead[gate.GateState](t, f.st, "gate", actorKeyFor(unit, "gate.pr", "PR#42"), gategen.KeyGateDomainState)
	full := observeRead[gate.GateState](t, f.st, "gate", actorKeyFor(unit, "gate.pr", "PR#43"), gategen.KeyGateDomainState)
	cooldown := observeRead[observeCooldownRecord](t, f.st, "reflex_cooldown", actorKeyFor(unit, mergeAddr, "PR#43"), cooldownKey)
	if _, ok := partial.Slots["ci"]; !ok || len(partial.Slots) != 1 || len(full.Slots) != 2 || cooldown.SuppressedCount != 1 || !cooldown.LastSucceededAt.Equal(observeNow()) || len(f.runner.calls) != 1 || f.runner.calls[0].Causal.ResourceKey != "PR#43" {
		t.Fatalf("unexpected runtime fixture: partial %+v full %+v cooldown %+v calls %+v", partial, full, cooldown, f.runner.calls)
	}
}
func assertObservePartial(t *testing.T, row engine.InstanceSnapshot) {
	t.Helper()
	if row.ResourceKey != "PR#42" || row.UrgencyRank != 1 || row.GateSlots.Filled != 1 || row.GateSlots.Total != 2 || !slices.Equal(row.GateSlots.MissingSlots, []string{"review"}) {
		t.Fatalf("wrong partial gate: %+v", row)
	}
}
func assertObserveGraph(t *testing.T, g observeGraph, plan *lang.CompiledPlan) {
	t.Helper()
	wantNodes := []struct {
		addr, kind string
		col        int
	}{
		{"signal.fixture_status.pr", "signal", 0}, {"signal.fixture_status.review", "signal", 0},
		{"gate.pr", "gate", 1}, {"timeout.sla", "timeout", 2},
		{mergeAddr, "reflex", 3}, {"retire.merged", "retire", 4},
	}
	byAddr := map[string]engine.TopologyNode{}
	for _, n := range g.Nodes {
		byAddr[n.Address] = n
	}
	if len(g.Nodes) != len(wantNodes) {
		t.Fatalf("wrong number of graph nodes: %+v", g.Nodes)
	}
	for _, w := range wantNodes {
		if n, ok := byAddr[w.addr]; !ok || n.Col != w.col || n.Kind != w.kind {
			t.Errorf("want %s %s in column %d, got %+v", w.addr, w.kind, w.col, n)
		}
	}
	if n := byAddr["gate.pr"]; n.InFlightCount != 1 {
		t.Errorf("gate should have one in-flight instance: %+v", n)
	}
	if n := byAddr[mergeAddr]; n.ActiveCooldownCount != 1 || n.TotalSuppressedCooldown != 1 {
		t.Errorf("reflex cooldown counts: %+v", n)
	}
	if len(g.Edges) != len(plan.Edges) {
		t.Fatalf("wrong number of graph edges: %+v", g.Edges)
	}
	for _, e := range plan.Edges {
		if !slices.Contains(g.Edges, engine.TopologyEdge{From: e.From, To: e.To, Kind: e.Kind}) {
			t.Errorf("missing edge %+v in %+v", e, g.Edges)
		}
	}
}

func assertNoObserveEffects(t *testing.T, f *observeFixture) {
	t.Helper()
	ids, err := f.st.ListActors(t.Context(), "reflex_triage")
	observeOK(t, err)
	if len(ids) != 0 || len(f.runner.calls) != 0 || f.audit.writes.Load() != 0 {
		t.Fatalf("unexpected audit writes %d, audit actors %v, runner calls %+v", f.audit.writes.Load(), ids, f.runner.calls)
	}
}

func testObserveTriage(t *testing.T) {
	for _, tc := range []struct {
		name, confirm, reason                            string
		phase                                            domain.ReflexPhase
		domainRevoked, controlRevoked, archived, offload bool
		want                                             int
	}{
		{name: "wrong_confirmation", confirm: "wrong", reason: "retry", want: 400},
		{name: "short_reason", confirm: "op-42", reason: " x ", want: 400},
		{name: "terminal_action", phase: domain.PhaseSucceeded, want: 409},
		{name: "domain_revoked", domainRevoked: true, want: 409},
		{name: "control_revoked", controlRevoked: true, want: 409},
		{name: "archived_unit", archived: true, want: 409},
		{name: "complex_offload", offload: true, want: 409},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newObserveFixture(t)
			unit := ops
			if tc.archived {
				unit = "archived-unit"
				putUnit(t, f.st, unit, "/ops/ci", store.VisibilityPublic, store.UnitStatusArchived)
			}
			phase := tc.phase
			if phase == "" {
				phase = domain.PhaseUnknown
			}
			execution := spi.ExecutionPureNetworkIO
			if tc.offload {
				execution = spi.ExecutionComplexOffload
			}
			id := seedObserveAction(t, f.st, unit, "PR#42", phase, tc.domainRevoked, tc.controlRevoked, execution)
			before := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState)
			control := observeRead[observeEnvelope](t, f.st, "reflex", id, actorrt.KeyActorEnvelope)
			unitBefore := f.unit(t, unit)
			assertNoObserveEffects(t, f)
			confirm, reason := tc.confirm, tc.reason
			if confirm == "" {
				confirm, reason = "op-42", "retry now"
			}
			rr := f.post(t, triagePath, triageBody(unit, confirm, "force_retry", reason))
			assertNoObserveEffects(t, f)
			if got := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState); !reflect.DeepEqual(got, before) {
				t.Fatalf("rejected triage changed state: before %+v, after %+v", before, got)
			}
			if got := observeRead[observeEnvelope](t, f.st, "reflex", id, actorrt.KeyActorEnvelope); !reflect.DeepEqual(got, control) {
				t.Fatalf("rejected triage changed control: %+v", got)
			}
			if got := f.unit(t, unit); !reflect.DeepEqual(got, unitBefore) {
				t.Fatalf("rejected triage changed unit: %+v", got)
			}
			observeStatus(t, rr, tc.want)
		})
	}
	for _, tc := range []observeDecision{
		{"confirm_succeeded", domain.PhaseUnknown, "", domain.PhaseSucceeded, "cooldown"},
		{"abort", domain.PhaseManualReview, "", domain.PhaseAborted, "aborted"},
		{"force_retry", domain.PhaseUnknown, spi.ActionStatusSucceeded, domain.PhaseSucceeded, "cooldown"},
		{"force_retry", domain.PhaseUnknown, spi.ActionStatusConflict, domain.PhaseAborted, "conflict_aborted"},
		{"force_retry", domain.PhaseUnknown, spi.ActionStatusUnknown, domain.PhaseManualReview, "manual_review"},
	} {
		t.Run(tc.decision+"_"+tc.status, func(t *testing.T) { testObserveDecision(t, tc) })
	}
}

type observeDecision struct {
	decision string
	initial  domain.ReflexPhase
	receipt  spi.ActionStatus
	final    domain.ReflexPhase
	status   string
}

func assertObserveAudit(t *testing.T, f *observeFixture, id, decision string) {
	t.Helper()
	audit := observeRead[engine.TriageAuditRecord](t, f.st, "reflex_triage", id, auditKey)
	if audit.OperationID != "op-42" || audit.Decision != decision || audit.Reason != "checked remote" || audit.OperatorType != "user" || audit.OperatorID != "operator" || !audit.DecidedAt.Equal(observeNow()) {
		t.Fatalf("incorrect audit record: %+v", audit)
	}
}
func testObserveDecision(t *testing.T, tc observeDecision) {
	t.Helper()
	f := newObserveFixture(t)
	id := seedObserveAction(t, f.st, ops, "PR#42", tc.initial, false, false, spi.ExecutionPureNetworkIO)
	original := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState)
	remindAt := observeNow().Add(time.Minute)
	observeOK(t, f.st.UpsertReminder(t.Context(), store.ReminderRecord{ActorType: "reflex", ActorID: id, Name: actors.ReflexRetryReminder, DueAt: remindAt, UpdatedAt: observeNow()}))
	assertNoObserveEffects(t, f)
	f.runner.status = tc.receipt
	f.runner.beforeExecute = func() { assertObserveAudit(t, f, id, tc.decision) }
	rr := f.post(t, triagePath, triageBody(ops, "op-42", tc.decision, "checked remote"))
	reply := observeDecode[engine.ActionSnapshot](t, rr)
	if reply.UnitID != ops || reply.ReflexAddr != mergeAddr || reply.ResourceKey != "PR#42" || reply.OperationID != "op-42" || reply.EffectiveStatus != tc.status {
		t.Fatalf("triage response: %s", rr.Body)
	}
	assertObserveAudit(t, f, id, tc.decision)
	if count := f.audit.writes.Load(); count != 1 {
		t.Fatalf("triage wrote the audit %d times, want 1", count)
	}
	stored := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState)
	env := observeRead[observeEnvelope](t, f.st, "reflex", id, actorrt.KeyActorEnvelope)
	if stored.State.OperationID != "op-42" || stored.State.Phase != tc.final || env.Control.Phase != actors.ReflexPhase(tc.final) || len(env.Outbox) != 0 || env.NextOutboxSeq != 7 || !reflect.DeepEqual(stored.ActionSpec, original.ActionSpec) {
		t.Fatalf("wrong persisted triage: %+v %+v", stored, env)
	}
	assertObserveExecution(t, f, tc, original, stored)
	if tc.final == domain.PhaseSucceeded {
		cooldown := observeRead[observeCooldownRecord](t, f.st, "reflex_cooldown", actorKeyFor(ops, mergeAddr, "PR#42"), cooldownKey)
		if stored.State.LastSucceededAt == nil || !stored.State.LastSucceededAt.Equal(observeNow()) || !cooldown.LastSucceededAt.Equal(observeNow()) {
			t.Fatalf("success without cooldown: %+v %+v", stored.State, cooldown)
		}
	}
	reminders, err := f.st.ListDueReminders(t.Context(), remindAt)
	observeOK(t, err)
	for _, r := range reminders {
		if r.ActorType == "reflex" && r.ActorID == id && r.Name == actors.ReflexRetryReminder {
			t.Fatalf("retry reminder survived triage: %+v", r)
		}
	}
	// An ordinary event drains any downstream success mistakenly queued by triage.
	ingestObserveEvent(t, f, ops, "unrelated", "PR#42", "ignored", 1)
	if got := f.unit(t, ops); got.Status != store.UnitStatusActive {
		t.Fatalf("triage cascaded to retire: %+v", got)
	}
}
func assertObserveExecution(t *testing.T, f *observeFixture, tc observeDecision, original, stored reflex.PersistedReflexDomain) {
	t.Helper()
	if tc.decision != "force_retry" {
		if len(f.runner.calls) != 0 || stored.State.Attempt != original.State.Attempt {
			t.Fatalf("manual decision executed an action: %+v", f.runner.calls)
		}
		return
	}
	expected := original.ActionSpec
	expected.Causal.OperationID = "op-42:triage:2"
	if len(f.runner.calls) != 1 || !reflect.DeepEqual(f.runner.calls[0], expected) || stored.State.Attempt != 2 {
		t.Fatalf("retry did not execute one clone with a new ID: %+v, persisted attempt %d", f.runner.calls, stored.State.Attempt)
	}
}

func testObserveRevoke(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"missing_confirmation", `{"reason":"stop now"}`},
		{"wrong_confirmation", revokeBody("another-unit")},
		{"short_reason", `{"confirm_unit_id":"ops-unit","reason":" x "}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newObserveFixture(t)
			before := f.unit(t, ops)
			rr := f.post(t, revokePath, tc.body)
			assertNoObserveEffects(t, f)
			if after := f.unit(t, ops); !reflect.DeepEqual(after, before) {
				t.Fatalf("invalid revoke mutated unit: %+v", after)
			}
			observeStatus(t, rr, http.StatusBadRequest)
		})
	}
	t.Run("archive_and_conflict", func(t *testing.T) {
		f := newObserveFixture(t)
		id := seedObserveAction(t, f.st, ops, "PR#42", domain.PhaseUnknown, false, false, spi.ExecutionPureNetworkIO)
		rr := f.post(t, revokePath, revokeBody(ops))
		assertNoObserveEffects(t, f)
		observeStatus(t, rr, http.StatusOK)
		archived := f.unit(t, ops)
		if archived.Status != store.UnitStatusArchived || archived.ArchivedAt == nil || !archived.ArchivedAt.Equal(observeNow()) || archived.RetireReason != "stop now" {
			t.Fatalf("unit was not archived with reason: %+v", archived)
		}
		persisted := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState)
		control := observeRead[observeEnvelope](t, f.st, "reflex", id, actorrt.KeyActorEnvelope)
		if !persisted.State.Revoked || !control.Control.Revoked {
			t.Fatalf("unit archived without revoking action: %+v %+v", persisted, control)
		}
		repeated := f.post(t, revokePath, `{"confirm_unit_id":"ops-unit","reason":"changed reason"}`)
		assertNoObserveEffects(t, f)
		if after := f.unit(t, ops); !reflect.DeepEqual(after, archived) {
			t.Fatalf("repeated revoke changed archive: %+v", after)
		}
		observeStatus(t, repeated, http.StatusConflict)
	})
}

func testObserveConcurrentTriage(t *testing.T) {
	f := newObserveFixture(t)
	id := seedObserveAction(t, f.st, ops, "PR#42", domain.PhaseUnknown, false, false, spi.ExecutionPureNetworkIO)
	f.runner.status = spi.ActionStatusSucceeded
	entered := make(chan struct{})
	release := make(chan struct{})
	secondExecuted := make(chan struct{})
	var executes atomic.Int32
	f.runner.beforeExecute = func() {
		if executes.Add(1) == 1 {
			close(entered)
			<-release
			return
		}
		close(secondExecuted)
	}
	req := engine.TriageRequest{
		UnitID: ops, ReflexAddr: mergeAddr, ResourceKey: "PR#42", OperationID: "op-42",
		Decision: "force_retry", Reason: "retry now", OperatorType: "user", OperatorID: "operator",
	}
	firstErr := make(chan error, 1)
	go func() {
		_, err := f.e.TriageAction(t.Context(), req)
		firstErr <- err
	}()
	<-entered
	secondErr := make(chan error, 1)
	go func() {
		_, err := f.e.TriageAction(t.Context(), req)
		secondErr <- err
	}()
	select {
	case <-secondExecuted:
		t.Fatal("concurrent triage bypassed per-actor serialization")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-firstErr; err != nil {
		t.Fatalf("first triage failed: %v", err)
	}
	if err := <-secondErr; !errors.Is(err, engine.ErrInvalidTriageState) {
		t.Fatalf("second triage error = %v, want ErrInvalidTriageState", err)
	}
	if got := executes.Load(); got != 1 {
		t.Fatalf("runner executed %d times, want 1", got)
	}
	if got := f.audit.writes.Load(); got != 1 {
		t.Fatalf("audit writes = %d, want 1", got)
	}
	stored := observeRead[reflex.PersistedReflexDomain](t, f.st, "reflex", id, reflex.KeyReflexDomainState)
	if stored.State.Phase != domain.PhaseSucceeded || stored.State.Attempt != 2 || stored.State.OperationID != "op-42" {
		t.Fatalf("unexpected final state after serialized triage: %+v", stored.State)
	}
	if len(f.runner.calls) != 1 {
		t.Fatalf("runner calls = %d, want 1", len(f.runner.calls))
	}
}

func testObserveBoundary(t *testing.T) {
	path := filepath.Join("..", "runtime", "engine", "observe.go")
	src, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	observeOK(t, err)
	for _, spec := range src.Imports {
		imp, err := strconv.Unquote(spec.Path.Value)
		observeOK(t, err)
		if strings.Contains(imp, "/internal/authz") || strings.Contains(imp, "/internal/server") || strings.HasPrefix(imp, "modernc.org/sqlite") || slices.Contains(strings.Split(imp, "/"), "nib") {
			t.Errorf("forbidden engine observation import %q", imp)
		}
	}
	assertObserveSourceBoundary(t)
	f := newObserveFixture(t)
	bare := http.NewServeMux()
	server.RegisterObserveRoutes(bare)
	// Exercise method-specific registration and the auth middleware even with the
	// pending handlers. A missing route normally returns 404 rather than 405.
	for _, path := range []string{"/api/v1/overview", topologyPath, "/api/v1/actions", triagePath, revokePath} {
		rr := f.request(t, "operator", http.MethodDelete, path, "")
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("DELETE %s got %d: %s", path, rr.Code, rr.Body)
		}
		if rr := serve(t, bare, http.MethodDelete, path, "", nil); rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("package registrar: DELETE %s got %d: %s", path, rr.Code, rr.Body)
		}
	}
	rr := serve(t, f.h, http.MethodGet, "/api/v1/overview", "", nil)
	if rr.Code != http.StatusUnauthorized || decodeErrorEnvelope(t, rr).Error.Code != "unauthorized" {
		t.Fatalf("unauthenticated overview got %d: %s", rr.Code, rr.Body)
	}
}

func assertObserveSourceBoundary(t *testing.T) {
	t.Helper()
	enginePath := filepath.Join("..", "runtime", "engine", "engine.go")
	engineFile, err := parser.ParseFile(token.NewFileSet(), enginePath, nil, 0)
	observeOK(t, err)
	ast.Inspect(engineFile, func(n ast.Node) bool {
		ident, ok := n.(*ast.Ident)
		if ok && strings.Contains(strings.ToLower(ident.Name), "triage") {
			t.Errorf("engine.go must not contain Slice 041 triage identifier %q", ident.Name)
		}
		return true
	})
	observePath := filepath.Join("..", "runtime", "engine", "observe.go")
	observeFile, err := parser.ParseFile(token.NewFileSet(), observePath, nil, 0)
	observeOK(t, err)
	owned := make(map[string]bool)
	for _, decl := range observeFile.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			owned[d.Name.Name] = true
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					owned[s.Name.Name] = true
				case *ast.ValueSpec:
					for _, name := range s.Names {
						owned[name.Name] = true
					}
				}
			}
		}
	}
	for _, name := range []string{"TriageAction", "triageGate", "triageGates", "triageGateKey"} {
		if !owned[name] {
			t.Errorf("observe.go must own %s", name)
		}
	}
}

func TestObserveErrorSentinelsAreDistinct(t *testing.T) {
	if errors.Is(engine.ErrActionNotFound, engine.ErrUnitNotFound) || errors.Is(engine.ErrInvalidTriageState, engine.ErrActionRevoked) {
		t.Fatal("observation sentinels must remain distinguishable")
	}
}
