package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
)

type fakeNeuronObserver struct {
	mu           sync.Mutex
	st           store.Store
	snapshots    []engine.NeuronSnapshot
	listErr      error
	sleepErr     error
	wakeErr      error
	resolveErr   error
	sleepCalls   []lifecycleCall
	wakeCalls    []lifecycleCall
	resolveCalls []lifecycleCall
	listCalls    []string
}

type lifecycleCall struct {
	unitID string
	reason string
}

func (f *fakeNeuronObserver) ListNeuronSnapshots(_ context.Context, unitID string) ([]engine.NeuronSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls = append(f.listCalls, unitID)
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.snapshots, nil
}

func (f *fakeNeuronObserver) SleepUnit(_ context.Context, unitID, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sleepCalls = append(f.sleepCalls, lifecycleCall{unitID: unitID, reason: reason})
	if f.sleepErr != nil {
		return f.sleepErr
	}
	return f.transition(unitID, store.UnitStatusDormant)
}

func (f *fakeNeuronObserver) WakeUnit(_ context.Context, unitID, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wakeCalls = append(f.wakeCalls, lifecycleCall{unitID: unitID, reason: reason})
	if f.wakeErr != nil {
		return f.wakeErr
	}
	return f.transition(unitID, store.UnitStatusActive)
}

func (f *fakeNeuronObserver) ResolveUnit(_ context.Context, unitID, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolveCalls = append(f.resolveCalls, lifecycleCall{unitID: unitID, reason: reason})
	if f.resolveErr != nil {
		return f.resolveErr
	}
	return f.transition(unitID, store.UnitStatusResolved)
}

func (f *fakeNeuronObserver) transition(unitID string, status store.UnitStatus) error {
	if f.st == nil {
		return nil
	}
	ctx := context.Background()
	rec, found, err := f.st.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return engine.ErrUnitNotFound
	}
	rec.Status = status
	rec.UpdatedAt = time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC)
	if status == store.UnitStatusResolved {
		archivedAt := rec.UpdatedAt
		rec.ArchivedAt = &archivedAt
	} else {
		rec.ArchivedAt = nil
	}
	return f.st.UpsertUnit(ctx, rec)
}

type fakeBlindspotReader struct {
	mu        sync.Mutex
	samples   []blindspot.BlindspotSample
	seen      int64
	dropped   int64
	err       error
	lastScope string
	lastLimit int
	calls     int
}

func (f *fakeBlindspotReader) ListSamples(_ context.Context, scopeKey string, limit int) ([]blindspot.BlindspotSample, int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastScope = scopeKey
	f.lastLimit = limit
	if f.err != nil {
		return nil, 0, 0, f.err
	}
	return f.samples, f.seen, f.dropped, nil
}

type neuronRoutesFixture struct {
	st        *store.MemStore
	neurons   *fakeNeuronObserver
	blindspot *fakeBlindspotReader
	handler   http.Handler
}

func newNeuronRoutesFixture(t *testing.T, withNeurons, withBlindspot, withStore bool) *neuronRoutesFixture {
	t.Helper()
	f := &neuronRoutesFixture{
		neurons: &fakeNeuronObserver{snapshots: []engine.NeuronSnapshot{{
			UnitID:      "ops-unit",
			NeuronAddr:  "neuron.euv_story_research",
			ResourceKey: "story#1",
			Potential:   0.72,
			Threshold:   1.0,
			UpdatedAt:   time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		}}},
		blindspot: &fakeBlindspotReader{
			samples: []blindspot.BlindspotSample{{
				SignalID:       "ev-wild-1",
				SignalType:     "erya_context_linked",
				ResourceKey:    "global",
				ObservedAt:     time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
				PayloadExcerpt: "unmatched wild signal",
			}},
			seen:    7,
			dropped: 2,
		},
	}
	if withStore {
		st := store.NewMemStore()
		t.Cleanup(func() { _ = st.Close() })
		f.st = st
		putDir(t, st, "/", store.VisibilityPublic, false)
		putDir(t, st, "/ops", store.VisibilityPublic, false)
		putDir(t, st, "/sec", store.VisibilityPrivate, false)
		putGrant(t, st, "/", store.PrincipalUser, "owner", store.RoleOwner)
		putGrant(t, st, "/", store.PrincipalUser, "root-operator", store.RoleOperator)
		putGrant(t, st, "/", store.PrincipalUser, "root-viewer", store.RoleViewer)
		putGrant(t, st, "/", store.PrincipalAgent, "root-agent", store.RoleViewer)
		putGrant(t, st, "/ops", store.PrincipalUser, "viewer", store.RoleViewer)
		putGrant(t, st, "/ops", store.PrincipalUser, "operator", store.RoleOperator)
		putGrant(t, st, "/ops", store.PrincipalAgent, "agent", store.RoleViewer)
		putGrant(t, st, "/ops", store.PrincipalAgent, "agent-operator", store.RoleOperator)
		putUnit(t, st, "ops-unit", "/ops", store.VisibilityPublic, store.UnitStatusActive)
		putUnit(t, st, "sec-unit", "/sec", store.VisibilityPrivate, store.UnitStatusActive)
		putUnit(t, st, "override-unit", "/ops", store.VisibilityPrivate, store.UnitStatusActive)
		resolvedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		if err := st.UpsertUnit(context.Background(), store.UnitRecord{
			UnitID: "resolved-unit", PlanRevision: "r1", SourcePath: "specs/x", Status: store.UnitStatusResolved,
			AuthzEpoch: 1, CreatedAt: resolvedAt, UpdatedAt: resolvedAt, ArchivedAt: &resolvedAt,
			DirPath: "/ops", Visibility: store.VisibilityPublic,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertUnit(context.Background(), store.UnitRecord{
			UnitID: "archived-unit", PlanRevision: "r1", SourcePath: "specs/x", Status: store.UnitStatusArchived,
			AuthzEpoch: 1, CreatedAt: resolvedAt, UpdatedAt: resolvedAt, ArchivedAt: &resolvedAt,
			DirPath: "/ops", Visibility: store.VisibilityPublic,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertUnit(context.Background(), store.UnitRecord{
			UnitID: "hidden-resolved-unit", PlanRevision: "r1", SourcePath: "specs/x", Status: store.UnitStatusResolved,
			AuthzEpoch: 1, CreatedAt: resolvedAt, UpdatedAt: resolvedAt, ArchivedAt: &resolvedAt,
			DirPath: "/sec", Visibility: store.VisibilityPrivate,
		}); err != nil {
			t.Fatal(err)
		}
		f.neurons.st = st
		putUnit(t, st, "vanished-unit", "/ops", store.VisibilityPublic, store.UnitStatusActive)
	}
	cfg := server.ServerConfig{
		Auth: server.AuthConfig{Tokens: []server.TokenEntry{
			{Token: "owner-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "owner"}},
			{Token: "operator-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "operator"}},
			{Token: "viewer-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "viewer"}},
			{Token: "agent-token", Principal: authz.Principal{Type: store.PrincipalAgent, ID: "agent"}},
			{Token: "agent-operator-token", Principal: authz.Principal{Type: store.PrincipalAgent, ID: "agent-operator"}},
			{Token: "stranger-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "stranger"}},
			{Token: "root-operator-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "root-operator"}},
			{Token: "root-viewer-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "root-viewer"}},
			{Token: "root-agent-token", Principal: authz.Principal{Type: store.PrincipalAgent, ID: "root-agent"}},
		}},
	}
	if f.st != nil {
		cfg.Store = f.st
	}
	if withNeurons {
		cfg.Neurons = f.neurons
	}
	if withBlindspot {
		cfg.Blindspot = f.blindspot
	}
	f.handler = server.New(cfg)
	return f
}

func neuronRequest(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestNeuronHandlers_PermissionScopedEndpoints(t *testing.T) {
	t.Parallel()
	f := newNeuronRoutesFixture(t, true, true, true)

	t.Run("neurons_reads_and_404_zero_leak", func(t *testing.T) {
		rr := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/ops-unit/neurons", "viewer-token", "")
		if rr.Code != http.StatusOK {
			t.Fatalf("viewer neurons status = %d, want 200 body=%s", rr.Code, rr.Body)
		}
		var got []engine.NeuronSnapshot
		if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0].UnitID != "ops-unit" || got[0].Potential != 0.72 {
			t.Fatalf("unexpected snapshots: %+v", got)
		}

		denied := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/sec-unit/neurons", "viewer-token", "")
		missing := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/missing-unit/neurons", "viewer-token", "")
		override := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/override-unit/neurons", "stranger-token", "")
		for name, resp := range map[string]*httptest.ResponseRecorder{
			"private dir":  denied,
			"missing":      missing,
			"unit private": override,
		} {
			if resp.Code != http.StatusNotFound {
				t.Fatalf("%s neurons status = %d, want 404 body=%s", name, resp.Code, resp.Body)
			}
		}
		if denied.Body.String() != missing.Body.String() || override.Body.String() != missing.Body.String() {
			t.Fatalf("404 bodies leak existence: denied=%q override=%q missing=%q", denied.Body.String(), override.Body.String(), missing.Body.String())
		}
	})

	t.Run("lifecycle_validation_and_permissions", func(t *testing.T) {
		badAction := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"pause","confirm_unit_id":"ops-unit","reason":"long enough reason"}`)
		if badAction.Code != http.StatusBadRequest {
			t.Fatalf("invalid action status = %d, want 400", badAction.Code)
		}
		badConfirm := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"sleep","confirm_unit_id":"other","reason":"long enough reason"}`)
		if badConfirm.Code != http.StatusBadRequest {
			t.Fatalf("confirm mismatch status = %d, want 400", badConfirm.Code)
		}
		badReason := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"sleep","confirm_unit_id":"ops-unit","reason":"  abc  "}`)
		if badReason.Code != http.StatusBadRequest {
			t.Fatalf("short reason status = %d, want 400", badReason.Code)
		}

		for _, token := range []string{"viewer-token", "agent-token"} {
			rr := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", token,
				`{"action":"sleep","confirm_unit_id":"ops-unit","reason":"maintenance window"}`)
			if rr.Code != http.StatusForbidden {
				t.Fatalf("%s lifecycle status = %d, want 403 body=%s", token, rr.Code, rr.Body)
			}
		}

		sleep := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"sleep","confirm_unit_id":"ops-unit","reason":"maintenance window"}`)
		if sleep.Code != http.StatusOK {
			t.Fatalf("sleep status = %d, want 200 body=%s", sleep.Code, sleep.Body)
		}
		wake := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"wake","confirm_unit_id":"ops-unit","reason":"resume traffic"}`)
		if wake.Code != http.StatusOK {
			t.Fatalf("wake status = %d, want 200 body=%s", wake.Code, wake.Body)
		}
		resolve := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token",
			`{"action":"resolve","confirm_unit_id":"ops-unit","reason":"incident closed"}`)
		if resolve.Code != http.StatusOK {
			t.Fatalf("resolve status = %d, want 200 body=%s", resolve.Code, resolve.Body)
		}
		if len(f.neurons.sleepCalls) != 1 || f.neurons.sleepCalls[0] != (lifecycleCall{"ops-unit", "maintenance window"}) {
			t.Fatalf("unexpected sleep calls: %+v", f.neurons.sleepCalls)
		}
		if len(f.neurons.wakeCalls) != 1 || len(f.neurons.resolveCalls) != 1 {
			t.Fatalf("unexpected lifecycle calls: wake=%+v resolve=%+v", f.neurons.wakeCalls, f.neurons.resolveCalls)
		}
	})

	t.Run("lifecycle_terminal_and_missing_mapping", func(t *testing.T) {
		f.neurons.wakeErr = engine.ErrUnitArchived
		conflict := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/resolved-unit/lifecycle", "operator-token",
			`{"action":"wake","confirm_unit_id":"resolved-unit","reason":"try to revive"}`)
		if conflict.Code != http.StatusConflict {
			t.Fatalf("resolved wake status = %d, want 409 body=%s", conflict.Code, conflict.Body)
		}
		f.neurons.wakeErr = nil

		f.neurons.sleepErr = engine.ErrUnitNotFound
		notFound := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/vanished-unit/lifecycle", "operator-token",
			`{"action":"sleep","confirm_unit_id":"vanished-unit","reason":"suspend unit"}`)
		if notFound.Code != http.StatusNotFound {
			t.Fatalf("vanished sleep status = %d, want 404 body=%s", notFound.Code, notFound.Body)
		}
		f.neurons.sleepErr = nil

		denied := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/sec-unit/lifecycle", "viewer-token",
			`{"action":"sleep","confirm_unit_id":"sec-unit","reason":"maintenance window"}`)
		missing := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/missing-unit/lifecycle", "viewer-token",
			`{"action":"sleep","confirm_unit_id":"missing-unit","reason":"maintenance window"}`)
		if denied.Code != http.StatusNotFound || missing.Code != http.StatusNotFound {
			t.Fatalf("lifecycle 404 codes: denied=%d missing=%d", denied.Code, missing.Code)
		}
		if denied.Body.String() != missing.Body.String() {
			t.Fatalf("lifecycle 404 leak: denied=%q missing=%q", denied.Body.String(), missing.Body.String())
		}
	})

	t.Run("blindspot_requires_root_governance", func(t *testing.T) {
		for _, token := range []string{"root-viewer-token", "root-operator-token", "root-agent-token", "stranger-token"} {
			rr := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples", token, "")
			if rr.Code != http.StatusForbidden {
				t.Fatalf("%s blindspot status = %d, want 403 body=%s", token, rr.Code, rr.Body)
			}
		}
		owner := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples", "owner-token", "")
		if owner.Code != http.StatusOK {
			t.Fatalf("owner blindspot status = %d, want 200 body=%s", owner.Code, owner.Body)
		}
		var payload struct {
			Samples           []blindspot.BlindspotSample `json:"samples"`
			SeenCount         int64                       `json:"seen_count"`
			DroppedQuotaCount int64                       `json:"dropped_quota_count"`
		}
		if err := json.Unmarshal(owner.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if len(payload.Samples) != 1 || payload.SeenCount != 7 || payload.DroppedQuotaCount != 2 {
			t.Fatalf("unexpected blindspot payload: %+v", payload)
		}
		if f.blindspot.lastScope != "global" || f.blindspot.lastLimit != 50 {
			t.Fatalf("blindspot reader args = scope %q limit %d, want global/50", f.blindspot.lastScope, f.blindspot.lastLimit)
		}

		f.blindspot.samples = nil
		empty := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples", "owner-token", "")
		if empty.Code != http.StatusOK {
			t.Fatalf("empty blindspot status = %d", empty.Code)
		}
		if !strings.Contains(empty.Body.String(), `"samples":[]`) {
			t.Fatalf("empty samples must serialize as []: %s", empty.Body)
		}

		for _, raw := range []string{"0", "-1", "257", "not-a-number"} {
			rr := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples?limit="+raw, "owner-token", "")
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("limit=%s status = %d, want 400", raw, rr.Code)
			}
		}
		explicit := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples?limit=5", "owner-token", "")
		if explicit.Code != http.StatusOK || f.blindspot.lastLimit != 5 {
			t.Fatalf("limit=5 status=%d lastLimit=%d", explicit.Code, f.blindspot.lastLimit)
		}
	})
}

func TestNeuronHandlers_ServiceUnavailableGuards(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		withStore   bool
		withNeurons bool
		withBlind   bool
		wantNeurons int
		wantLife    int
		wantBlind   int
	}{
		{name: "store nil", withStore: false, withNeurons: true, withBlind: true, wantNeurons: 503, wantLife: 503, wantBlind: 503},
		{name: "neurons nil", withStore: true, withNeurons: false, withBlind: true, wantNeurons: 503, wantLife: 503, wantBlind: 200},
		{name: "blindspot nil", withStore: true, withNeurons: true, withBlind: false, wantNeurons: 200, wantLife: 200, wantBlind: 503},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newNeuronRoutesFixture(t, tc.withNeurons, tc.withBlind, tc.withStore)
			lifeBody := `{"action":"sleep","confirm_unit_id":"ops-unit","reason":"maintenance window"}`
			neurons := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/ops-unit/neurons", "owner-token", "")
			life := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "owner-token", lifeBody)
			blind := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples", "owner-token", "")
			if neurons.Code != tc.wantNeurons {
				t.Fatalf("neurons status = %d, want %d body=%s", neurons.Code, tc.wantNeurons, neurons.Body)
			}
			if life.Code != tc.wantLife {
				t.Fatalf("lifecycle status = %d, want %d body=%s", life.Code, tc.wantLife, life.Body)
			}
			if blind.Code != tc.wantBlind {
				t.Fatalf("blindspot status = %d, want %d body=%s", blind.Code, tc.wantBlind, blind.Body)
			}
		})
	}

	t.Run("503_precedes_body_and_query_decoding", func(t *testing.T) {
		f := newNeuronRoutesFixture(t, false, false, true)
		life := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "owner-token", `{not json`)
		if life.Code != http.StatusServiceUnavailable {
			t.Fatalf("lifecycle with bad body and nil neurons status = %d, want 503", life.Code)
		}
		blind := neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples?limit=bogus", "owner-token", "")
		if blind.Code != http.StatusServiceUnavailable {
			t.Fatalf("blindspot with bad limit and nil reader status = %d, want 503", blind.Code)
		}
	})
}

func TestNeuronHandlers_ListErrorMapping(t *testing.T) {
	t.Parallel()
	f := newNeuronRoutesFixture(t, true, true, true)
	f.neurons.listErr = engine.ErrUnitNotFound
	rr := neuronRequest(f.handler, http.MethodGet, "/api/v1/units/ops-unit/neurons", "viewer-token", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("list ErrUnitNotFound status = %d, want 404", rr.Code)
	}
	f.neurons.listErr = errors.New("boom")
	rr = neuronRequest(f.handler, http.MethodGet, "/api/v1/units/ops-unit/neurons", "viewer-token", "")
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("list internal error status = %d, want 500", rr.Code)
	}

	f.blindspot.err = store.ErrInvalidArgument
	rr = neuronRequest(f.handler, http.MethodGet, "/api/v1/blindspot/samples", "owner-token", "")
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("blindspot invalid argument status = %d, want 400", rr.Code)
	}

}

func TestNeuronHandlers_LifecycleTerminalConflict(t *testing.T) {
	t.Parallel()
	f := newNeuronRoutesFixture(t, true, true, true)
	actions := []string{"sleep", "wake", "resolve"}
	for _, unitID := range []string{"archived-unit", "resolved-unit"} {
		before, found, err := f.st.GetUnit(context.Background(), unitID)
		if err != nil || !found {
			t.Fatalf("load terminal unit %q: found=%v err=%v", unitID, found, err)
		}
		for _, action := range actions {
			body := `{"action":"` + action + `","confirm_unit_id":"` + unitID + `","reason":"operator retry"}`
			rr := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/"+unitID+"/lifecycle", "operator-token", body)
			if rr.Code != http.StatusConflict {
				t.Fatalf("%s %s status = %d, want 409 body=%s", unitID, action, rr.Code, rr.Body)
			}
		}
		after, found, err := f.st.GetUnit(context.Background(), unitID)
		if err != nil || !found {
			t.Fatalf("reload terminal unit %q: found=%v err=%v", unitID, found, err)
		}
		if after.Status != before.Status || !after.UpdatedAt.Equal(before.UpdatedAt) {
			t.Fatalf("terminal unit %q mutated: before=%+v after=%+v", unitID, before, after)
		}
	}
	if len(f.neurons.sleepCalls)+len(f.neurons.wakeCalls)+len(f.neurons.resolveCalls) != 0 {
		t.Fatalf("terminal lifecycle must not reach observer: sleep=%v wake=%v resolve=%v",
			f.neurons.sleepCalls, f.neurons.wakeCalls, f.neurons.resolveCalls)
	}
	hidden := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/hidden-resolved-unit/lifecycle", "operator-token",
		`{"action":"resolve","confirm_unit_id":"hidden-resolved-unit","reason":"operator retry"}`)
	missing := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/missing-unit/lifecycle", "operator-token",
		`{"action":"resolve","confirm_unit_id":"missing-unit","reason":"operator retry"}`)
	if hidden.Code != http.StatusNotFound || missing.Code != http.StatusNotFound {
		t.Fatalf("hidden/missing terminal status = %d/%d, want 404/404", hidden.Code, missing.Code)
	}
	if hidden.Body.String() != missing.Body.String() {
		t.Fatalf("hidden terminal unit leaked existence: hidden=%q missing=%q", hidden.Body.String(), missing.Body.String())
	}
}

func TestNeuronHandlers_LifecycleHumanOperatorOnly(t *testing.T) {
	t.Parallel()
	f := newNeuronRoutesFixture(t, true, true, true)
	for _, action := range []string{"sleep", "wake", "resolve"} {
		body := `{"action":"` + action + `","confirm_unit_id":"ops-unit","reason":"agent automation"}`
		rr := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "agent-operator-token", body)
		if rr.Code != http.StatusForbidden {
			t.Fatalf("agent operator %s status = %d, want 403 body=%s", action, rr.Code, rr.Body)
		}
	}
	if len(f.neurons.sleepCalls)+len(f.neurons.wakeCalls)+len(f.neurons.resolveCalls) != 0 {
		t.Fatalf("agent operator lifecycle reached observer: sleep=%v wake=%v resolve=%v",
			f.neurons.sleepCalls, f.neurons.wakeCalls, f.neurons.resolveCalls)
	}
	for _, action := range []string{"sleep", "wake", "resolve"} {
		body := `{"action":"` + action + `","confirm_unit_id":"ops-unit","reason":"human operator"}`
		rr := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/ops-unit/lifecycle", "operator-token", body)
		if rr.Code != http.StatusOK {
			t.Fatalf("human operator %s status = %d, want 200 body=%s", action, rr.Code, rr.Body)
		}
	}
	if len(f.neurons.sleepCalls) != 1 || len(f.neurons.wakeCalls) != 1 || len(f.neurons.resolveCalls) != 1 {
		t.Fatalf("human lifecycle calls = sleep %d wake %d resolve %d, want 1/1/1",
			len(f.neurons.sleepCalls), len(f.neurons.wakeCalls), len(f.neurons.resolveCalls))
	}
}

func TestNeuronHandlers_LifecyclePrivateUnitOverride404(t *testing.T) {
	t.Parallel()
	f := newNeuronRoutesFixture(t, true, true, true)
	override := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/override-unit/lifecycle", "stranger-token",
		`{"action":"sleep","confirm_unit_id":"override-unit","reason":"maintenance window"}`)
	missing := neuronRequest(f.handler, http.MethodPost, "/api/v1/units/missing-unit/lifecycle", "stranger-token",
		`{"action":"sleep","confirm_unit_id":"missing-unit","reason":"maintenance window"}`)
	if override.Code != http.StatusNotFound || missing.Code != http.StatusNotFound {
		t.Fatalf("private override/missing status = %d/%d, want 404/404", override.Code, missing.Code)
	}
	if override.Body.String() != missing.Body.String() {
		t.Fatalf("private unit override leaked existence: override=%q missing=%q", override.Body.String(), missing.Body.String())
	}
	if len(f.neurons.sleepCalls) != 0 {
		t.Fatalf("private unit lifecycle reached observer: %v", f.neurons.sleepCalls)
	}
}
