package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/sofa"
	"github.com/zclconf/go-cty/cty"
)

func TestWatchCLI_DirectoryFlagsAndBoundaryFilter_Slice039(t *testing.T) {
	t.Parallel()
	stateDir := t.TempDir()
	source := filepath.Join(t.TempDir(), "unit.nerv.hcl")
	writeFile(t, source, []byte(minimalHCL))
	opts := cli.Options{}
	root := requireJSON[watch.WatchEntry](t, step2Add(t, opts, stateDir, source, "root"), cli.ExitOK)
	rootPath := step2WatchPath(stateDir, "active", "root")
	step2RequireEntry(t, root, "root", store.UnitStatusActive, rootPath)

	for _, tc := range []struct{ id, dir, visibility string }{
		{"exact", "/ops", "public"}, {"child", "/ops/ci/", "internal"}, {"prefix", "/ops2", "private"},
	} {
		r := step2Add(t, opts, stateDir, source, tc.id, "--dir="+tc.dir, "--visibility="+tc.visibility)
		entry := requireJSON[watch.WatchEntry](t, r, cli.ExitOK)
		dir := strings.TrimSuffix(tc.dir, "/")
		wantPath := step2WatchPath(stateDir, filepath.Join("active", strings.TrimPrefix(dir, "/")), tc.id)
		step2RequireEntry(t, entry, tc.id, store.UnitStatusActive, wantPath)
		if entry.DirPath != dir || entry.Visibility != store.Visibility(tc.visibility) {
			t.Fatalf("watch add JSON for %q: %+v, want dir=%q visibility=%q", tc.id, entry, dir, tc.visibility)
		}
	}

	assertWatchCLIFilter(t, stateDir, "/ops", []string{"child", "exact"})
	assertWatchCLIFilter(t, stateDir, "/ops/ci/", []string{"child"})
	assertWatchCLIFilter(t, stateDir, "/ops2", []string{"prefix"})
	assertWatchCLIFilter(t, stateDir, "/", []string{"child", "exact", "prefix", "root"})
}

func assertWatchCLIFilter(t *testing.T, stateDir, dir string, want []string) {
	t.Helper()
	r := runCLI(t.Context(), cli.Options{}, "watch", "list", "--state-dir="+stateDir, "--json", "--dir="+dir)
	r.requireCode(t, cli.ExitOK)
	if r.stderr != "" {
		t.Fatalf("JSON output left bytes on stderr: %q", r.stderr)
	}
	var entries []watch.WatchEntry
	if err := json.Unmarshal([]byte(r.stdout), &entries); err != nil || entries == nil {
		t.Fatalf("watch list must emit one non-null JSON array: stdout=%q stderr=%q decode=%v", r.stdout, r.stderr, err)
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.UnitID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		t.Fatalf("watch list --dir %q returned %q, want %q", dir, ids, want)
	}
}

func TestWatchCLI_InvalidDirectoryOptions_Slice039(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, command, flag, value string
	}{
		{"add_traversal", "add", "dir", "../bad"},
		{"list_traversal", "list", "dir", "../bad"},
		{"invalid_visibility", "add", "visibility", "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := t.TempDir()
			source := filepath.Join(t.TempDir(), "invalid.nerv.hcl")
			writeFile(t, source, []byte(minimalHCL))
			args := []string{"watch", tc.command, "--state-dir=" + state}
			if tc.command == "add" {
				args = append(args, source)
			}
			r := runCLI(t.Context(), cli.Options{}, append(args, "--"+tc.flag+"="+tc.value)...)
			r.requireCode(t, cli.ExitUsageOrValidationError)
			if r.stdout != "" || !strings.Contains(r.stderr, tc.value) {
				t.Fatalf("missing diagnostic for invalid %s value %q: %+v", tc.flag, tc.value, r)
			}
			if got := step2List(t, cli.Options{}, state); len(got) != 0 {
				t.Fatalf("invalid options created watches: %+v", got)
			}
			requireAbsent(t, step2WatchPath(state, "active", "invalid"))
		})
	}
}

func TestWatchUpdateCLI_Adversarial(t *testing.T) {
	t.Parallel()
	t.Run("rejects_memory_driver", func(t *testing.T) {
		t.Parallel()
		state := t.TempDir()
		source := filepath.Join(t.TempDir(), "v2.nerv.hcl")
		writeFile(t, source, []byte(statusHCL))
		r := runCLI(t.Context(), cli.Options{}, "watch", "update", "unit", source, "--state-dir="+state, "--db-driver=memory")
		r.requireError(t, cli.ExitUsageOrValidationError)
		if !strings.Contains(r.stderr, "memory") || !strings.Contains(r.stderr, "persistent") {
			t.Fatalf("memory rejection diagnostics = %q", r.stderr)
		}
		requireAbsent(t, filepath.Join(state, "nerv.db"))
		requireAbsent(t, filepath.Join(state, "watches"))
	})

	t.Run("sqlite_round_trip_and_compile_failure", func(t *testing.T) {
		t.Parallel()
		state := t.TempDir()
		v1 := filepath.Join(t.TempDir(), "v1.nerv.hcl")
		v2 := filepath.Join(t.TempDir(), "v2.nerv.hcl")
		bad := filepath.Join(t.TempDir(), "bad.nerv.hcl")
		writeFile(t, v1, []byte(minimalHCL))
		writeFile(t, v2, []byte(statusHCL))
		writeFile(t, bad, []byte(secretHCL))

		added := requireJSON[watch.WatchEntry](t, step2Add(t, cli.Options{}, state, v1, "unit"), cli.ExitOK)
		active := step2WatchPath(state, "active", "unit")
		if got := string(readFile(t, active)); got != minimalHCL {
			t.Fatalf("active v1 bytes = %q", got)
		}
		updated := requireJSON[watch.WatchEntry](t, runCLI(t.Context(), cli.Options{}, "watch", "update", "unit", v2,
			"--state-dir="+state, "--json"), cli.ExitOK)
		if updated.UnitID != "unit" || updated.Status != store.UnitStatusActive || updated.PlanRevision == added.PlanRevision {
			t.Fatalf("watch update entry = %+v (v1 revision %q)", updated, added.PlanRevision)
		}
		if got := string(readFile(t, active)); got != statusHCL {
			t.Fatalf("active v2 bytes = %q", got)
		}
		if got := step2OnlyWatch(t, step2List(t, cli.Options{}, state)); got.PlanRevision != updated.PlanRevision {
			t.Fatalf("persisted revision = %q, want %q", got.PlanRevision, updated.PlanRevision)
		}

		rejected := runCLI(t.Context(), cli.Options{}, "watch", "update", "unit", bad,
			"--state-dir="+state, "--json")
		rejected.requireError(t, cli.ExitUsageOrValidationError)
		if !strings.Contains(rejected.stderr, "[NERV006]") {
			t.Fatalf("compile rejection missing [NERV006]: %q", rejected.stderr)
		}
		if got := string(readFile(t, active)); got != statusHCL {
			t.Fatalf("failed watch update changed disk bytes: %q", got)
		}
		if got := step2OnlyWatch(t, step2List(t, cli.Options{}, state)); got.PlanRevision != updated.PlanRevision {
			t.Fatalf("failed watch update changed persisted revision: %q", got.PlanRevision)
		}
		missing := runCLI(t.Context(), cli.Options{}, "watch", "update", "missing", v2, "--state-dir="+state)
		missing.requireCode(t, cli.ExitRuntimeError)
	})

	t.Run("server_put_source_cutover_and_v2_routing", func(t *testing.T) {
		t.Parallel()
		f := newStep2Fixture(t)
		observed := &step2ObservedSofa{Provider: sofa.NewProvider()}
		opts := f.options(t)
		opts.Providers = step2Providers(t, observed)
		state := t.TempDir()
		st := &listenStore{MemStore: store.NewMemStore(), polled: make(chan struct{})}
		reg := store.NewRegistry()
		if err := reg.Register("fixture", func(context.Context, string) (store.Store, error) { return st, nil }); err != nil {
			t.Fatal(err)
		}
		opts.StoreRegistry = reg

		v1Source := f.intakeSource(t)
		requireJSON[watch.WatchEntry](t, step2Add(t, opts, state, v1Source, "intake", "--db-driver=fixture"), cli.ExitOK)
		before, found, err := st.GetUnit(t.Context(), "intake")
		if err != nil || !found {
			t.Fatalf("lookup added unit: found=%t err=%v", found, err)
		}
		now := step2Epoch.UTC()
		if err := st.UpsertDirectory(t.Context(), store.DirectoryRecord{
			Path: "/", Visibility: store.VisibilityPublic, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertGrant(t.Context(), store.DirectoryGrant{
			DirPath: "/", PrincipalType: store.PrincipalUser, PrincipalID: "alice", Role: store.RoleOwner, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}

		v1Bytes := readFile(t, v1Source)
		v2Source := strings.Replace(string(v1Bytes), `reflex "sofa_new_run" "dispatch"`, `reflex "sofa_new_run" "dispatch_v2"`, 1)
		if v2Source == string(v1Bytes) {
			t.Fatal("v2 fixture did not rename the reflex node")
		}
		body, err := json.Marshal(map[string]string{
			"confirm_unit_id": "intake",
			"reason":          "hot cutover test",
			"source_hcl":      v2Source,
		})
		if err != nil {
			t.Fatal(err)
		}

		args := []string{"server", "--dev", "--listen=127.0.0.1:0", "--state-dir=" + state, "--db-driver=fixture",
			"--api-token=alice-token:user:alice", "--origin-id=" + step2Origin,
			"--watch-sync-interval=25ms", "--reminder-interval=25ms", "--trusted-bot-id=" + step2Bot}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		out := make(listenOutput, 2)
		var stderr strings.Builder
		done := make(chan int, 1)
		go func() { done <- cli.Execute(ctx, args, out, &stderr, opts) }()
		var base string
		select {
		case line := <-out:
			base = strings.TrimSuffix(strings.TrimPrefix(line, "listening on "), "\n")
			if _, err := url.Parse(base); err != nil {
				t.Fatalf("bad readiness line %q: %v", line, err)
			}
		case code := <-done:
			t.Fatalf("server exited before readiness: code=%d stderr=%q", code, stderr.String())
		case <-ctx.Done():
			t.Fatal("server did not become ready")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/api/v1/units/intake/source", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer alice-token")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT source: status=%d body=%q err=%v", resp.StatusCode, respBody, readErr)
		}
		var entry watch.WatchEntry
		if err := json.Unmarshal(respBody, &entry); err != nil {
			t.Fatalf("decode PUT source response %q: %v", respBody, err)
		}
		if entry.UnitID != "intake" || entry.Status != store.UnitStatusActive || entry.PlanRevision == before.PlanRevision ||
			entry.AuthzEpoch != before.AuthzEpoch+1 {
			t.Fatalf("PUT source entry = %+v, before=%+v", entry, before)
		}
		after, found, err := st.GetUnit(t.Context(), "intake")
		if err != nil || !found || after.PlanRevision != entry.PlanRevision || after.AuthzEpoch != entry.AuthzEpoch ||
			after.DirPath != before.DirPath || after.Visibility != before.Visibility {
			t.Fatalf("persisted cutover unit = %+v found=%t err=%v", after, found, err)
		}
		active := step2WatchPath(state, "active", "intake")
		if got := string(readFile(t, active)); got != v2Source {
			t.Fatalf("active source after PUT = %q, want %q", got, v2Source)
		}

		f.github.seed(f.github.comment(1, 42, "maintainer", step2Order))
		deadline := time.NewTimer(12 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for len(f.sofa.snapshot()) < 1 || len(f.github.snapshot().replies) < 1 {
			select {
			case code := <-done:
				t.Fatalf("server exited before v2 reflex executed: code=%d stderr=%q", code, stderr.String())
			case <-deadline.C:
				t.Fatalf("v2 reflex did not execute after cutover: sofa=%d github=%d polls=%d", len(f.sofa.snapshot()), len(f.github.snapshot().replies), len(f.github.snapshot().polls))
			case <-ticker.C:
			}
		}
		step2AssertIntake(t, f, observed)

		cancel()
		select {
		case code := <-done:
			if code != cli.ExitOK {
				t.Fatalf("server shutdown code=%d stderr=%q", code, stderr.String())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("server shutdown stalled")
		}
	})
}

func TestWatchUpdateCLI_QC001RejectedCutoverKeepsProviderBridge(t *testing.T) {
	t.Parallel()
	httpFixture := &qc001HTTPFixture{updatedAt: step2Epoch, polls: make(map[string]int)}
	server := httptest.NewServer(httpFixture)
	t.Cleanup(server.Close)

	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"gh": step2GitAuth})
	if err != nil {
		t.Fatal(err)
	}
	registry := step2Providers(t, sofa.NewProvider())
	if err := registry.Register(qc001RejectProvider{}); err != nil {
		t.Fatal(err)
	}
	opts := cli.Options{
		Secrets:    secrets,
		HTTPClient: server.Client(),
		Now:        func() time.Time { return step2Epoch },
		Providers:  registry,
	}
	v1Source := compilePluginFixture(t, registry, qc001Source(server.URL, "acme/a", "from-a", false))
	v2Source := compilePluginFixture(t, registry, qc001Source(server.URL, "acme/b", "from-b", true))
	v1Bytes := readFile(t, v1Source)
	v2Bytes := readFile(t, v2Source)

	state := t.TempDir()
	step2Add(t, opts, state, v1Source, "unit", "--db-driver=sqlite").requireCode(t, cli.ExitOK)
	st, err := cli.DefaultStoreRegistry().Open(t.Context(), "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	now := step2Epoch.UTC()
	if err := st.UpsertDirectory(t.Context(), store.DirectoryRecord{Path: "/", Visibility: store.VisibilityPublic, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertGrant(t.Context(), store.DirectoryGrant{DirPath: "/", PrincipalType: store.PrincipalUser, PrincipalID: "alice", Role: store.RoleOwner, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	before, found, err := st.GetUnit(t.Context(), "unit")
	if err != nil || !found {
		t.Fatalf("lookup v1 unit: found=%t err=%v", found, err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	out := make(listenOutput, 2)
	var stderr strings.Builder
	done := make(chan int, 1)
	args := []string{"server", "--dev", "--listen=127.0.0.1:0", "--state-dir=" + state,
		"--api-token=alice-token:user:alice", "--origin-id=qc001",
		"--watch-sync-interval=25ms", "--reminder-interval=25ms", "--trusted-bot-id=qc001-bot"}
	go func() { done <- cli.Execute(ctx, args, out, &stderr, opts) }()
	var base string
	select {
	case line := <-out:
		base = strings.TrimSuffix(strings.TrimPrefix(line, "listening on "), "\n")
		if _, err := url.Parse(base); err != nil {
			t.Fatalf("bad readiness line %q: %v", line, err)
		}
	case code := <-done:
		t.Fatalf("server exited before readiness: code=%d stderr=%q", code, stderr.String())
	case <-ctx.Done():
		t.Fatal("server did not become ready")
	}
	waitQC001 := func(description string, ready func() bool) {
		t.Helper()
		deadline := time.NewTimer(7 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			if ready() {
				return
			}
			select {
			case code := <-done:
				t.Fatalf("server exited before %s: code=%d stderr=%q", description, code, stderr.String())
			case <-deadline.C:
				t.Fatalf("timed out waiting for %s", description)
			case <-ticker.C:
			}
		}
	}
	waitQC001("initial repo A poll and reflex", func() bool {
		return httpFixture.pollCount("acme/a") >= 1 && httpFixture.postCount("acme/a") >= 1
	})

	body, err := json.Marshal(map[string]string{
		"confirm_unit_id": "unit",
		"reason":          "attempt repo B with broken second poller",
		"source_hcl":      string(v2Bytes),
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/api/v1/units/unit/source", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer alice-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	respBody, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("rejected v2 cutover unexpectedly succeeded: body=%s", respBody)
	}

	active := step2WatchPath(state, "active", "unit")
	if got := readFile(t, active); string(got) != string(v1Bytes) {
		t.Fatalf("rejected cutover changed active bytes: %q", got)
	}
	after, found, err := st.GetUnit(t.Context(), "unit")
	if err != nil || !found {
		t.Fatalf("lookup rejected unit: found=%t err=%v", found, err)
	}
	if after.PlanRevision != before.PlanRevision || after.AuthzEpoch != before.AuthzEpoch || after.Status != before.Status {
		t.Fatalf("rejected cutover changed record: before=%+v after=%+v", before, after)
	}

	aPollsBefore := httpFixture.pollCount("acme/a")
	bPollsAtFailure := httpFixture.pollCount("acme/b")
	waitQC001("recovered v1 collector to poll repo A", func() bool {
		return httpFixture.pollCount("acme/a") >= aPollsBefore+2
	})
	if got := httpFixture.pollCount("acme/b"); got != bPollsAtFailure {
		t.Fatalf("rejected v2 collector continued polling repo B: %d -> %d", bPollsAtFailure, got)
	}

	aPostsBefore := httpFixture.postCount("acme/a")
	httpFixture.setUpdatedAt(step2Epoch.Add(2 * time.Minute))
	waitQC001("v1 reflex to receive repo A after rejected cutover", func() bool {
		return httpFixture.postCount("acme/a") > aPostsBefore
	})
	if httpFixture.postCount("acme/b") != 0 {
		t.Fatalf("v1 reflex targeted repo B after rejected cutover")
	}
	for _, post := range httpFixture.postsSnapshot() {
		if post.repo == "acme/b" {
			t.Fatalf("unexpected provider write to repo B: %+v", post)
		}
	}

	cancel()
	select {
	case code := <-done:
		if code != cli.ExitOK {
			t.Fatalf("server shutdown code=%d stderr=%q", code, stderr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server shutdown stalled")
	}
}

func TestWatchUpdateCLI_QC012LegacyReconcileRouteAfterCutoverRestart(t *testing.T) {
	t.Parallel()
	fakeSofa := &step2FakeSofa{gets: make(map[string]int)}
	fakeSofa.server = httptest.NewServer(http.HandlerFunc(fakeSofa.serveHTTP))
	t.Cleanup(fakeSofa.server.Close)
	fakeSofa.succeedUpstream()

	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"sf": step2SofAuth})
	if err != nil {
		t.Fatal(err)
	}
	transport := step2Transport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme+"://"+r.URL.Host != fakeSofa.server.URL {
			return nil, fmt.Errorf("unexpected HTTP target %s", r.URL.Host)
		}
		clone := r.Clone(r.Context())
		clone.Header.Set("X-Nerv-Test-Transport", "injected")
		return fakeSofa.server.Client().Transport.RoundTrip(clone)
	})
	provider := &qc012RouteProvider{executes: make(map[string]int), reconciles: make(map[string]int)}
	registry := step2Providers(t, sofa.NewProvider())
	if err := registry.Register(provider); err != nil {
		t.Fatal(err)
	}
	compile := func(target string) string {
		return compilePluginFixture(t, registry, fmt.Sprintf(qc012Source, fakeSofa.server.URL, target))
	}
	v1Source := compile("A")
	v2Source := compile("B")
	opts := cli.Options{
		Secrets:    secrets,
		HTTPClient: &http.Client{Transport: transport, Timeout: 2 * time.Second},
		Now:        func() time.Time { return step2Epoch },
		Providers:  registry,
	}

	state := t.TempDir()
	step2Add(t, opts, state, v1Source, "unit", "--db-driver=sqlite").requireCode(t, cli.ExitOK)
	st, err := cli.DefaultStoreRegistry().Open(t.Context(), "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	before, found, err := st.GetUnit(t.Context(), "unit")
	if err != nil || !found {
		t.Fatalf("lookup v1 unit: found=%t err=%v", found, err)
	}

	first := startStep2Daemon(t, opts, state)
	first.until(t, "v1 reconcilable operation to enter reconciling", func() bool {
		state := watchReflexState(t, st, "qc012_route_action")
		return provider.executeCount("A") == 1 && state.Phase == reflexdomain.PhaseReconciling && state.OperationID != ""
	})
	inFlight := watchReflexState(t, st, "qc012_route_action")
	first.stop(t)

	updated := runCLI(t.Context(), opts, "watch", "update", "unit", v2Source,
		"--state-dir="+state, "--db-driver=sqlite", "--json")
	updated.requireCode(t, cli.ExitOK)
	afterUpdate, found, err := st.GetUnit(t.Context(), "unit")
	if err != nil || !found || afterUpdate.PlanRevision == before.PlanRevision {
		t.Fatalf("offline v2 update did not change revision: before=%+v after=%+v found=%t err=%v", before, afterUpdate, found, err)
	}

	coldOpts := opts
	coldOpts.Now = nil
	cold := startStep2Daemon(t, coldOpts, state)
	var settled reflexdomain.ReflexState
	cold.until(t, "legacy operation to reconcile read-only against provider A", func() bool {
		settled = watchReflexState(t, st, "qc012_route_action")
		return settled.OperationID == inFlight.OperationID && settled.Phase == reflexdomain.PhaseSucceeded
	})
	cold.stop(t)

	if got := provider.executeCount("A"); got != 1 {
		t.Fatalf("provider A execute count = %d, want 1", got)
	}
	if got := provider.executeCount("B"); got != 0 {
		t.Fatalf("recovery executed replacement provider B: count = %d", got)
	}
	if got := provider.reconcileCount("A"); got == 0 {
		t.Fatal("read-only recovery did not reach provider A")
	}
	if got := provider.reconcileCount("B"); got != 0 {
		t.Fatalf("legacy recovery targeted replacement provider B: count = %d", got)
	}
	if got := provider.totalExecutes(); got != 1 {
		t.Fatalf("recovery executed the action again: total executes = %d, want 1", got)
	}
	after, found, err := st.GetUnit(t.Context(), "unit")
	if err != nil || !found {
		t.Fatalf("lookup cutover unit: found=%t err=%v", found, err)
	}
	if after.AuthzEpoch != before.AuthzEpoch+1 || after.PlanRevision != afterUpdate.PlanRevision {
		t.Fatalf("cutover record did not advance: before=%+v after=%+v", before, after)
	}
}

func watchReflexState(t *testing.T, st store.Store, actionType string) reflexdomain.ReflexState {
	t.Helper()
	ids, err := st.ListActors(t.Context(), "reflex")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		sm, err := st.StateManager("reflex", id)
		if err != nil {
			t.Fatal(err)
		}
		var persisted reflexgen.PersistedReflexDomain
		err = sm.Get(t.Context(), reflexgen.KeyReflexDomainState, &persisted)
		if errors.Is(err, actorrt.ErrStateNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if persisted.ActionSpec.ActionType == actionType {
			return persisted.State
		}
	}
	return reflexdomain.ReflexState{}
}

type qc012RouteProvider struct {
	mu         sync.Mutex
	executes   map[string]int
	reconciles map[string]int
}

func (*qc012RouteProvider) Name() string { return "qc012" }

func (*qc012RouteProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:        plugin.KindReflex,
		Provider:    "qc012",
		TypeName:    "qc012_route_action",
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes: map[string]plugin.AttrSchema{
			"target": {Name: "target", Type: cty.String, Required: true},
		},
	}}
}

func (*qc012RouteProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, errors.New("qc012: pollers are not supported")
}

func (p *qc012RouteProvider) NewActionHandler(actionType string, cfgJSON []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != "qc012_route_action" {
		return nil, fmt.Errorf("qc012: unsupported action %q", actionType)
	}
	var cfg struct {
		Target string `json:"target"`
	}
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, err
	}
	if cfg.Target == "" {
		return nil, errors.New("qc012: target is required")
	}
	return &qc012RouteHandler{provider: p, target: cfg.Target}, nil
}

func (p *qc012RouteProvider) executeCount(target string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.executes[target]
}

func (p *qc012RouteProvider) reconcileCount(target string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reconciles[target]
}

func (p *qc012RouteProvider) totalExecutes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, count := range p.executes {
		total += count
	}
	return total
}

type qc012RouteHandler struct {
	provider *qc012RouteProvider
	target   string
}

func (h *qc012RouteHandler) Execute(_ context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.executes[h.target]++
	h.provider.mu.Unlock()
	return plugin.ActionReceipt{OperationID: req.Causal.OperationID, Status: plugin.ActionStatusUnknown}, nil
}

func (h *qc012RouteHandler) Reconcile(_ context.Context, operationID, _ string) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.reconciles[h.target]++
	h.provider.mu.Unlock()
	return plugin.ActionReceipt{OperationID: operationID, Status: plugin.ActionStatusSucceeded, RemoteRef: "qc012:" + h.target}, nil
}

const qc012Source = `
provider "sofa" {
  base_url = %[1]q
  token_ref = secret.sf.ref
}
signal "sofa_run_event" "bootstrap" {
  run_id = "ready"
  base_url = %[1]q
  token_ref = secret.sf.ref
  poll_interval = "40ms"
}
reflex "qc012_route_action" "r" {
  on = signal.sofa_run_event.bootstrap
  when = self.event.status == "SUCCEEDED"
  target = %[2]q
}
`

type qc001RejectProvider struct{}

func (qc001RejectProvider) Name() string { return "qc001reject" }

func (qc001RejectProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindSignal,
		Provider:  "qc001reject",
		TypeName:  "qc001reject_signal",
		Execution: plugin.ExecutionPureNetworkIO,
	}}
}

func (qc001RejectProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, errors.New("qc001: poller constructor rejected")
}

func (qc001RejectProvider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("qc001: unsupported action %q", actionType)
}

type qc001Post struct {
	repo string
	body string
}

type qc001HTTPFixture struct {
	mu        sync.Mutex
	updatedAt time.Time
	polls     map[string]int
	posts     []qc001Post
}

func (f *qc001HTTPFixture) pollCount(repo string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.polls[repo]
}

func (f *qc001HTTPFixture) postCount(repo string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, post := range f.posts {
		if post.repo == repo {
			count++
		}
	}
	return count
}

func (f *qc001HTTPFixture) postsSnapshot() []qc001Post {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.posts)
}

func (f *qc001HTTPFixture) setUpdatedAt(at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updatedAt = at
}

func (f *qc001HTTPFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		path, ok := strings.CutPrefix(r.URL.Path, "/repos/")
		if ok && strings.HasSuffix(path, "/pulls") {
			repo := strings.TrimSuffix(path, "/pulls")
			f.mu.Lock()
			f.polls[repo]++
			updated := f.updatedAt
			f.mu.Unlock()
			step2JSON(w, http.StatusOK, []map[string]any{{
				"number": 42, "state": "open", "merged_at": nil, "draft": false,
				"labels": []map[string]string{}, "updated_at": updated.Format(time.RFC3339Nano),
				"user": map[string]string{"login": "maintainer"},
				"head": map[string]string{"sha": "sha-1", "ref": "feature"},
				"base": map[string]string{"ref": "main"},
			}})
			return
		}
	}
	if r.Method == http.MethodPost {
		path, ok := strings.CutPrefix(r.URL.Path, "/repos/")
		if ok {
			repo, rest, found := strings.Cut(path, "/issues/")
			if found && strings.HasSuffix(rest, "/comments") {
				var request struct {
					Body string `json:"body"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Body == "" {
					http.Error(w, "invalid comment", http.StatusBadRequest)
					return
				}
				f.mu.Lock()
				f.posts = append(f.posts, qc001Post{repo: repo, body: request.Body})
				f.mu.Unlock()
				stamp := step2Epoch.Format(time.RFC3339)
				step2JSON(w, http.StatusCreated, map[string]any{
					"id": 100, "body": request.Body, "user": map[string]string{"login": "nerv-bot"},
					"author_association": "NONE", "created_at": stamp, "updated_at": stamp,
					"html_url":  "https://example.invalid/comment/100",
					"issue_url": "https://example.invalid/issues/42",
				})
				return
			}
		}
	}
	http.NotFound(w, r)
}

func compilePluginFixture(t *testing.T, providers *plugin.Registry, source string) string {
	t.Helper()
	dir := configDir(t, source)
	schemas := lang.NewSchemaRegistry()
	if err := providers.RegisterSchemas(schemas); err != nil {
		t.Fatal(err)
	}
	fixturePlan(t, dir, schemas, false)
	return filepath.Join(dir, "unit.nerv.hcl")
}

func qc001Source(serverURL, repo, body string, broken bool) string {
	extra := ""
	if broken {
		extra = "\nsignal \"qc001reject_signal\" \"bad\" {}\n"
	}
	return fmt.Sprintf(`
provider "github" {
  base_url = %[1]q
  token_ref = secret.gh.ref
}
signal "github_pr_state" "s" {
  repo = %[2]q
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "40ms"
}
reflex "github_comment_issue" "r" {
  on = signal.github_pr_state.s
  when = self.event.pr_number == 42
  issue_number = 42
  body = %[3]q
  repo = %[2]q
  origin_id = "qc001"
  base_url = %[1]q
  token_ref = secret.gh.ref
}
%[4]s`, serverURL, repo, body, extra)
}
