package server_test

import (
	"context"
	"encoding/json"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/shadow"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	shadowTestPrimaryJudge = "judge.typesafe_choice.triage"
	shadowTestJudgeA       = "judge.typesafe_choice.shadow_a"
	shadowTestJudgeB       = "judge.typesafe_choice.shadow_b"
)

type shadowSpyReader struct {
	recorder  *shadow.Recorder
	mu        sync.Mutex
	unitIDs   []string
	summary   []shadow.ShadowSummary
	diffs     []shadow.ShadowDiffRecord
	diffLimit int
	diffCalls int
}

func (s *shadowSpyReader) ListSummaries(ctx context.Context, unitIDs []string) ([]shadow.ShadowSummary, error) {
	s.mu.Lock()
	s.unitIDs = append([]string(nil), unitIDs...)
	s.mu.Unlock()
	if s.summary != nil {
		return s.summary, nil
	}
	return s.recorder.ListSummaries(ctx, unitIDs)
}

func (s *shadowSpyReader) ListDiffs(ctx context.Context, unitID, shadowJudge string, limit int) ([]shadow.ShadowDiffRecord, error) {
	s.mu.Lock()
	s.diffLimit = limit
	s.diffCalls++
	s.mu.Unlock()
	if s.diffs != nil {
		return s.diffs, nil
	}
	return s.recorder.ListDiffs(ctx, unitID, shadowJudge, limit)
}

func (s *shadowSpyReader) observedUnitIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.unitIDs...)
}

func (s *shadowSpyReader) observedDiffLimit() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.diffLimit, s.diffCalls
}

type shadowTestFixture struct {
	store   *store.MemStore
	reader  *shadow.Recorder
	spy     *shadowSpyReader
	handler http.Handler
}

func newShadowTestFixture(t *testing.T, withReader bool) *shadowTestFixture {
	t.Helper()
	st := store.NewMemStore()
	t.Cleanup(func() { _ = st.Close() })
	putDir(t, st, "/", store.VisibilityPublic, false)
	putDir(t, st, "/ops", store.VisibilityPublic, false)
	putDir(t, st, "/ops/nested", store.VisibilityPublic, false)
	putDir(t, st, "/sec", store.VisibilityPrivate, false)
	putDir(t, st, "/sec/deep", store.VisibilityPrivate, false)
	putDir(t, st, "/security", store.VisibilityPublic, false)

	putGrant(t, st, "/", store.PrincipalUser, "owner", store.RoleOwner)
	putGrant(t, st, "/ops", store.PrincipalUser, "viewer", store.RoleViewer)
	putGrant(t, st, "/sec", store.PrincipalUser, "owner", store.RoleOwner)

	putUnit(t, st, "ops-unit", "/ops", store.VisibilityPublic, store.UnitStatusActive)
	putUnit(t, st, "nested-unit", "/ops/nested", store.VisibilityPublic, store.UnitStatusActive)
	putUnit(t, st, "sec-unit", "/sec", store.VisibilityPrivate, store.UnitStatusActive)
	putUnit(t, st, "deep-sec-unit", "/sec/deep", store.VisibilityPrivate, store.UnitStatusActive)
	putUnit(t, st, "security-unit", "/security", store.VisibilityPublic, store.UnitStatusActive)

	reader := shadow.NewRecorder(st)
	f := &shadowTestFixture{store: st, reader: reader, spy: &shadowSpyReader{recorder: reader}}
	t.Cleanup(func() { _ = st.Close() })
	for i := 0; i < 3; i++ {
		if err := reader.RecordComparison(t.Context(), shadowTestRecord("ops-unit", shadowTestJudgeA, i, i%2 == 0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := reader.RecordComparison(t.Context(), shadowTestRecord("ops-unit", shadowTestJudgeB, 10, false)); err != nil {
		t.Fatal(err)
	}
	if err := reader.RecordComparison(t.Context(), shadowTestRecord("sec-unit", shadowTestJudgeA, 4, false)); err != nil {
		t.Fatal(err)
	}
	if err := reader.RecordComparison(t.Context(), shadowTestRecord("deep-sec-unit", shadowTestJudgeB, 5, true)); err != nil {
		t.Fatal(err)
	}
	if err := reader.RecordComparison(t.Context(), shadowTestRecord("security-unit", shadowTestJudgeA, 6, true)); err != nil {
		t.Fatal(err)
	}

	cfg := server.ServerConfig{
		Store: st,
		Auth: server.AuthConfig{Tokens: []server.TokenEntry{
			{Token: "owner-token", Principal: principal("owner")},
			{Token: "viewer-token", Principal: principal("viewer")},
			{Token: "stranger-token", Principal: principal("stranger")},
		}},
	}
	if withReader {
		cfg.Shadow = f.spy
	}
	f.handler = server.New(cfg)
	return f
}

func principal(id string) authz.Principal {
	return authz.Principal{Type: store.PrincipalUser, ID: id}
}

func shadowTestRecord(unitID, shadowJudge string, seq int, agreed bool) shadow.ShadowDiffRecord {
	primaryOutcome := protocol.JudgeOutcomeAnswered
	shadowOutcome := protocol.JudgeOutcomeAnswered
	if !agreed {
		shadowOutcome = protocol.JudgeOutcomeAbstain
	}
	return shadow.ShadowDiffRecord{
		UnitID:           unitID,
		ShadowJudge:      shadowJudge,
		PrimaryJudge:     shadowTestPrimaryJudge,
		ResourceKey:      "repo#" + strconv.Itoa(seq),
		EventID:          "ev-" + strconv.Itoa(seq),
		Agreed:           agreed,
		PrimaryOutcome:   primaryOutcome,
		ShadowOutcome:    shadowOutcome,
		PrimaryLatencyMS: int64(10 + seq),
		ShadowLatencyMS:  int64(20 + seq),
		ShadowCostUSD:    0.001,
		ObservedAt:       time.Date(2026, 1, 1, 0, 0, seq, 0, time.UTC),
	}
}

func shadowRequest(t *testing.T, h http.Handler, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func decodeShadowSummaries(t *testing.T, rr *httptest.ResponseRecorder) []shadow.ShadowSummary {
	t.Helper()
	var out []shadow.ShadowSummary
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode summaries: %v body=%s", err, rr.Body)
	}
	if out == nil {
		t.Fatalf("summaries response must be a non-nil JSON array: %s", rr.Body)
	}
	return out
}

func decodeShadowDiffs(t *testing.T, rr *httptest.ResponseRecorder) []shadow.ShadowDiffRecord {
	t.Helper()
	var out []shadow.ShadowDiffRecord
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode diffs: %v body=%s", err, rr.Body)
	}
	if out == nil {
		t.Fatalf("diffs response must be a non-nil JSON array: %s", rr.Body)
	}
	return out
}

func TestShadowRoutes_ServiceUnavailable(t *testing.T) {
	f := newShadowTestFixture(t, false)
	for _, path := range []string{"/api/v1/shadow/summary", "/api/v1/shadow/diffs?unit_id=ops-unit"} {
		rr := shadowRequest(t, f.handler, path, "owner-token")
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("GET %s status = %d, want 503, body=%s", path, rr.Code, rr.Body)
		}
		var envelope server.ErrorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.Error.Code != "unavailable" {
			t.Fatalf("GET %s error code = %q, want unavailable", path, envelope.Error.Code)
		}
	}
}

func TestShadowRoutes_AuthenticationAndArgumentValidation(t *testing.T) {
	f := newShadowTestFixture(t, true)
	for _, path := range []string{"/api/v1/shadow/summary", "/api/v1/shadow/diffs?unit_id=ops-unit"} {
		rr := shadowRequest(t, f.handler, path, "")
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET %s status = %d, want 401", path, rr.Code)
		}
	}
	invalidPaths := []string{
		"/api/v1/shadow/diffs",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=0",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=-1",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=101",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=abc",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=%20%20",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=%09",
	}
	for _, path := range invalidPaths {
		rr := shadowRequest(t, f.handler, path, "viewer-token")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400, body=%s", path, rr.Code, rr.Body)
		}
		var envelope server.ErrorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.Error.Code != "invalid_argument" {
			t.Fatalf("GET %s error code = %q, want invalid_argument", path, envelope.Error.Code)
		}
	}
}

func TestShadowRoutes_ExplicitBlankParameters(t *testing.T) {
	f := newShadowTestFixture(t, true)
	baseline := shadowRequest(t, f.handler, "/api/v1/shadow/summary?unit_id=missing-unit", "viewer-token")
	if baseline.Code != http.StatusNotFound {
		t.Fatalf("missing-unit baseline status = %d, want 404, body=%s", baseline.Code, baseline.Body)
	}
	for _, path := range []string{
		"/api/v1/shadow/summary?unit_id=",
		"/api/v1/shadow/summary?unit_id=%20%20",
		"/api/v1/shadow/summary?unit_id=%09",
	} {
		rr := shadowRequest(t, f.handler, path, "viewer-token")
		if rr.Code != baseline.Code || rr.Body.String() != baseline.Body.String() || rr.Header().Get("Content-Type") != baseline.Header().Get("Content-Type") {
			t.Fatalf("GET %s = %d %q (%s), want byte-identical missing-unit 404 %d %q (%s)",
				path, rr.Code, rr.Body.String(), rr.Header().Get("Content-Type"),
				baseline.Code, baseline.Body.String(), baseline.Header().Get("Content-Type"))
		}
	}
	if ids := f.spy.observedUnitIDs(); len(ids) != 0 {
		t.Fatalf("blank unit_id called shadow reader with %v", ids)
	}

	rr := shadowRequest(t, f.handler, "/api/v1/shadow/summary", "viewer-token")
	if rr.Code != http.StatusOK {
		t.Fatalf("omitted-key summary status = %d, want 200, body=%s", rr.Code, rr.Body)
	}
	ids := f.spy.observedUnitIDs()
	if !slices.Contains(ids, "ops-unit") || slices.Contains(ids, "sec-unit") {
		t.Fatalf("omitted-key summary reader ids = %v, want readable ops units without private sec-unit", ids)
	}

	rr = shadowRequest(t, f.handler, "/api/v1/shadow/diffs?unit_id=ops-unit", "viewer-token")
	if rr.Code != http.StatusOK {
		t.Fatalf("omitted-key diffs status = %d, want 200, body=%s", rr.Code, rr.Body)
	}
	limit, calls := f.spy.observedDiffLimit()
	if calls != 1 || limit != 50 {
		t.Fatalf("omitted-key diffs reader limit=%d calls=%d, want 50/1", limit, calls)
	}

	for _, path := range []string{
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=%20%20",
		"/api/v1/shadow/diffs?unit_id=ops-unit&limit=%09",
	} {
		rr := shadowRequest(t, f.handler, path, "viewer-token")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400, body=%s", path, rr.Code, rr.Body)
		}
		var envelope server.ErrorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.Error.Code != "invalid_argument" {
			t.Fatalf("GET %s error code = %q, want invalid_argument", path, envelope.Error.Code)
		}
	}
	if _, callsAfter := f.spy.observedDiffLimit(); callsAfter != calls {
		t.Fatalf("invalid blank limit invoked reader: calls=%d, want %d", callsAfter, calls)
	}
}

func TestShadowDualRun_Adversarial(t *testing.T) {
	t.Run("multiple shadow judges keep independent recorder state", func(t *testing.T) {
		st := store.NewMemStore()
		t.Cleanup(func() { _ = st.Close() })
		recorder := shadow.NewRecorder(st)
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, judge := range []string{shadowTestJudgeA, shadowTestJudgeB} {
			judge := judge
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- recorder.RecordComparison(t.Context(), shadowTestRecord("ops-unit", judge, 1, judge == shadowTestJudgeA))
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		summaries, err := recorder.ListSummaries(t.Context(), []string{"ops-unit"})
		if err != nil {
			t.Fatal(err)
		}
		if len(summaries) != 2 || summaries[0].ShadowJudge != shadowTestJudgeA || summaries[1].ShadowJudge != shadowTestJudgeB {
			t.Fatalf("multi-shadow summaries = %+v", summaries)
		}
		for _, summary := range summaries {
			if summary.TotalCompared != 1 {
				t.Fatalf("summary %+v collided with sibling shadow", summary)
			}
		}
	})

	t.Run("summary trims unreadable private units and honors directory subtree boundary", func(t *testing.T) {
		f := newShadowTestFixture(t, true)
		rr := shadowRequest(t, f.handler, "/api/v1/shadow/summary", "viewer-token")
		if rr.Code != http.StatusOK {
			t.Fatalf("viewer summary status = %d, body=%s", rr.Code, rr.Body)
		}
		_ = decodeShadowSummaries(t, rr)
		for _, unitID := range f.spy.observedUnitIDs() {
			if unitID == "sec-unit" || unitID == "deep-sec-unit" {
				t.Fatalf("viewer summary received unreadable unit %q (all=%v)", unitID, f.spy.observedUnitIDs())
			}
		}

		rr = shadowRequest(t, f.handler, "/api/v1/shadow/summary?dir=/sec", "viewer-token")
		if rr.Code != http.StatusNotFound {
			t.Fatalf("viewer private dir summary status = %d, want 404, body=%s", rr.Code, rr.Body)
		}

		rr = shadowRequest(t, f.handler, "/api/v1/shadow/summary?dir=/sec", "owner-token")
		if rr.Code != http.StatusOK {
			t.Fatalf("owner private dir summary status = %d, body=%s", rr.Code, rr.Body)
		}
		got := decodeShadowSummaries(t, rr)
		gotUnits := make([]string, 0, len(got))
		for _, summary := range got {
			gotUnits = append(gotUnits, summary.UnitID)
		}
		sort.Strings(gotUnits)
		if len(gotUnits) != 2 || gotUnits[0] != "deep-sec-unit" || gotUnits[1] != "sec-unit" {
			t.Fatalf("owner /sec subtree units = %v, want [deep-sec-unit sec-unit]", gotUnits)
		}
		for _, unitID := range f.spy.observedUnitIDs() {
			if unitID == "security-unit" || unitID == "ops-unit" {
				t.Fatalf("/sec summary crossed directory boundary: %v", f.spy.observedUnitIDs())
			}
		}
	})

	t.Run("unreadable and missing units return byte-identical 404 responses", func(t *testing.T) {
		f := newShadowTestFixture(t, true)
		cases := []string{
			"/api/v1/shadow/diffs?unit_id=sec-unit",
			"/api/v1/shadow/diffs?unit_id=missing-unit",
			"/api/v1/shadow/summary?unit_id=sec-unit",
			"/api/v1/shadow/summary?unit_id=missing-unit",
			"/api/v1/shadow/summary?dir=/sec",
			"/api/v1/shadow/summary?dir=/missing",
		}
		for i := 0; i < len(cases); i += 2 {
			denied := shadowRequest(t, f.handler, cases[i], "viewer-token")
			missing := shadowRequest(t, f.handler, cases[i+1], "viewer-token")
			if denied.Code != http.StatusNotFound || missing.Code != http.StatusNotFound {
				t.Fatalf("statuses %s=%d %s=%d, want 404/404", cases[i], denied.Code, cases[i+1], missing.Code)
			}
			if denied.Body.String() != missing.Body.String() {
				t.Fatalf("404 bodies differ for %s vs %s: %q vs %q", cases[i], cases[i+1], denied.Body.String(), missing.Body.String())
			}
			if denied.Header().Get("Content-Type") != missing.Header().Get("Content-Type") {
				t.Fatalf("404 content types differ for %s vs %s", cases[i], cases[i+1])
			}
		}
	})

	t.Run("diffs filter, cap, and preserve non-nil empty arrays", func(t *testing.T) {
		f := newShadowTestFixture(t, true)
		rr := shadowRequest(t, f.handler, "/api/v1/shadow/diffs?unit_id=ops-unit&limit=1", "viewer-token")
		if rr.Code != http.StatusOK {
			t.Fatalf("diffs limit=1 status = %d, body=%s", rr.Code, rr.Body)
		}
		limited := decodeShadowDiffs(t, rr)
		if len(limited) != 1 || limited[0].EventID != "ev-10" {
			t.Fatalf("latest limited diff = %+v, want ev-10", limited)
		}

		rr = shadowRequest(t, f.handler, "/api/v1/shadow/diffs?unit_id=ops-unit&shadow_judge="+shadowTestJudgeA+"&limit=100", "viewer-token")
		if rr.Code != http.StatusOK {
			t.Fatalf("filtered diffs status = %d, body=%s", rr.Code, rr.Body)
		}
		filtered := decodeShadowDiffs(t, rr)
		if len(filtered) != 3 {
			t.Fatalf("filtered diffs len = %d, want 3", len(filtered))
		}
		for _, diff := range filtered {
			if diff.ShadowJudge != shadowTestJudgeA {
				t.Fatalf("filtered diff leaked shadow judge %q", diff.ShadowJudge)
			}
		}

		f.spy.diffs = []shadow.ShadowDiffRecord{}
		f.spy.summary = []shadow.ShadowSummary{}
		rr = shadowRequest(t, f.handler, "/api/v1/shadow/diffs?unit_id=ops-unit", "viewer-token")
		if rr.Code != http.StatusOK || strings.TrimSpace(rr.Body.String()) != "[]" {
			t.Fatalf("empty diffs = status %d body %q", rr.Code, rr.Body.String())
		}
		rr = shadowRequest(t, f.handler, "/api/v1/shadow/summary?unit_id=ops-unit", "viewer-token")
		if rr.Code != http.StatusOK || strings.TrimSpace(rr.Body.String()) != "[]" {
			t.Fatalf("empty summaries = status %d body %q", rr.Code, rr.Body.String())
		}
	})

	t.Run("summary explicit unit filter only passes readable units", func(t *testing.T) {
		f := newShadowTestFixture(t, true)
		rr := shadowRequest(t, f.handler, "/api/v1/shadow/summary?unit_id=sec-unit", "viewer-token")
		if rr.Code != http.StatusNotFound {
			t.Fatalf("viewer explicit private unit status = %d, want 404", rr.Code)
		}
		rr = shadowRequest(t, f.handler, "/api/v1/shadow/summary?unit_id=ops-unit", "viewer-token")
		if rr.Code != http.StatusOK {
			t.Fatalf("viewer explicit readable unit status = %d, body=%s", rr.Code, rr.Body)
		}
		if ids := f.spy.observedUnitIDs(); len(ids) != 1 || ids[0] != "ops-unit" {
			t.Fatalf("explicit unit reader ids = %v, want [ops-unit]", ids)
		}
	})

	t.Run("non-test shadow, engine, and server sources do not import sqlite or nib", func(t *testing.T) {
		for _, relRoot := range []string{"internal/runtime/shadow", "internal/runtime/engine", "internal/server"} {
			root := filepath.Join("..", "..", relRoot)
			err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
					return nil
				}
				file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
				if err != nil {
					return err
				}
				for _, spec := range file.Imports {
					importPath, err := strconv.Unquote(spec.Path.Value)
					if err != nil {
						return err
					}
					lower := strings.ToLower(importPath)
					if strings.Contains(lower, "sqlite") || lower == "nib" || strings.HasSuffix(lower, "/nib") || strings.Contains(lower, "/nib/") || strings.Contains(lower, "adapters/nib") {
						t.Errorf("%s imports forbidden dependency %q", path, importPath)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("scan %s: %v", root, err)
			}
		}
	})
}
