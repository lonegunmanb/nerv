package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
)

const (
	step2Pending       = "nerv: Step 2 CLI is not implemented\n"
	step2Repo          = "acme/nerv"
	step2Poll          = "/repos/" + step2Repo + "/issues/comments"
	step2Runs          = "/api/v1/runs"
	step2Order         = "@themachine fix"
	step2Reply         = "acknowledged: @themachine fix"
	step2Bot           = "nerv-bot"
	step2Origin        = "test-intake"
	step2Run207        = "run-207"
	step2GitAuth       = "fixture-github-value"
	step2SofAuth       = "fixture-sofa-value"
	step2StaticSofAuth = "fixture-bootstrap-value"
)

var step2Epoch = time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

// TestStep2CLI_E2E keeps the original order and its echoed reply available on
// both daemon invocations, so a restarted daemon cannot pass by polling an empty feed.
func TestStep2CLI_E2E(t *testing.T) {
	t.Parallel()
	f := newStep2Fixture(t)
	src := f.intakeSource(t)
	step2AssertIssueInterpolation(t, src)
	state := filepath.Join(t.TempDir(), "state & checkpoint")
	active := step2WatchPath(state, "active", "intake")
	requireAbsent(t, active)
	f.github.seed(f.github.comment(1, 42, "maintainer", step2Order))
	observed := &step2ObservedSofa{Provider: sofa.NewProvider()}
	opts := f.options(t)
	opts.Providers = step2Providers(t, observed)

	added := step2Add(t, opts, state, src, "intake")
	entry := requireJSON[watch.WatchEntry](t, added, cli.ExitOK)
	step2RequireEntry(t, entry, "intake", store.UnitStatusActive, active)
	if strings.Contains(added.stdout, `\u0026`) {
		t.Fatalf("watch add escaped the state path: %s", added.stdout)
	}
	if got := step2OnlyWatch(t, step2List(t, opts, state)); got.PlanRevision != entry.PlanRevision || got.Status != store.UnitStatusActive {
		t.Fatalf("watch list did not persist the added entry: %+v", got)
	}

	d := startStep2Daemon(t, opts, state)
	d.until(t, "initial sofa run and GitHub reply", func() bool {
		return len(f.sofa.snapshot()) >= 1 && len(f.github.snapshot().replies) >= 1
	})
	step2WaitForGitCursor(t, d, state, 100)
	step2AssertIntake(t, f, observed)
	d.stop(t)

	before := len(f.github.snapshot().polls)
	cold := startStep2Daemon(t, opts, state)
	f.github.enableColdSentinel()
	cold.until(t, "durable cursor includes the cold-poll sentinel", func() bool {
		return len(f.github.snapshot().polls) >= before+2 && step2CursorAtLeast(t, state, 103)
	})
	cold.stop(t)
	polls := f.github.snapshot().polls[before:]
	if len(polls) < 2 || f.github.snapshot().postAttempts != 1 || f.sofa.postAttemptCount() != 1 {
		t.Fatalf("cold replay changed write attempt totals: github=%d sofa=%d polls=%d", f.github.snapshot().postAttempts, f.sofa.postAttemptCount(), len(polls))
	}
	resumeSince := step2Epoch.Add(99 * time.Second).Format(time.RFC3339) // GitHub queries with a one-second overlap.
	for _, poll := range polls[:2] {
		if poll.since != resumeSince || !slices.Contains(poll.ids, int64(1)) || !slices.Contains(poll.ids, int64(100)) {
			t.Fatalf("cold poll did not resume the durable watermark while seeing original and echoed comments: %+v", poll)
		}
	}
	step2AssertIntake(t, f, observed)
}

func TestStep2CLI_Adversarial(t *testing.T) {
	// Probe 1: two_factor_echo tests the real reply against each missing factor on a shared feed.
	// Probe 2: storage_and_validation checks driver dispatch, schema precedence, and fail-closed flags.
	// Probe 3: live_retire hot adds a unit, drives a successor over HTTP, and verifies durable archive state.
	// Probe 4: TestStep2CLI_E2E restarts the daemon over the same SQLite file and unchanged upstream feed.
	// Probe 5: single_binary verifies the command tree lives under cmd/nerv; the outer quality gate runs separately.
	t.Parallel()
	t.Run("two_factor_echo", testStep2TwoFactorEcho)
	t.Run("storage_and_validation", testStep2StorageAndValidation)
	t.Run("live_retire", testStep2LiveRetire)
	t.Run("single_binary", testStep2SingleBinary)
}

func TestStep2WriteAttemptOracles(t *testing.T) {
	f := newStep2Fixture(t)
	client := f.github.server.Client()
	req, _ := http.NewRequest(http.MethodPost, f.github.server.URL+"/repos/"+step2Repo+"/issues/42/comments", strings.NewReader(`{"body":"accepted"}`))
	req.Header.Set("Authorization", "Bearer "+step2GitAuth)
	req.Header.Set("X-Nerv-Test-Transport", "injected")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	unauthorized, _ := http.NewRequest(http.MethodPost, f.github.server.URL+"/repos/"+step2Repo+"/issues/42/comments", strings.NewReader(`{}`))
	_, err = client.Do(unauthorized)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.github.snapshot(); got.postAttempts != 2 || len(got.replies) != 1 {
		t.Fatalf("GitHub attempts=%d accepted=%d", got.postAttempts, len(got.replies))
	}

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	_ = writer.WriteField("run_id", "valid-run")
	_ = writer.WriteField("envs", `{}`)
	part, _ := writer.CreateFormFile("plan", "plan.sofaplan")
	_, _ = part.Write([]byte("plan"))
	_ = writer.Close()
	sofaReq, _ := http.NewRequest(http.MethodPost, f.sofa.server.URL+step2Runs, &body)
	sofaReq.Header.Set("Content-Type", writer.FormDataContentType())
	sofaReq.Header.Set("Authorization", "Bearer "+step2SofAuth)
	sofaReq.Header.Set("X-Nerv-Test-Transport", "injected")
	resp, err = client.Do(sofaReq)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	badReq, _ := http.NewRequest(http.MethodPost, f.sofa.server.URL+step2Runs, bytes.NewReader(body.Bytes()))
	badReq.Header.Set("Content-Type", writer.FormDataContentType())
	_, err = client.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	if attempts, accepted := f.sofa.postAttemptCount(), len(f.sofa.snapshot()); attempts != 2 || accepted != 1 {
		t.Fatalf("sofa attempts=%d accepted=%d", attempts, accepted)
	}
}

func testStep2TwoFactorEcho(t *testing.T) {
	t.Parallel()
	f := newStep2Fixture(t)
	f.github.enableControls()
	state := t.TempDir()
	f.github.seed(f.github.comment(1, 42, "maintainer", step2Order))
	opts := f.options(t)
	step2Add(t, opts, state, f.intakeSource(t), "intake").requireCode(t, cli.ExitOK)
	d := startStep2Daemon(t, opts, state)
	// The genuine bot reply, an untrusted sender with the real marker, and a
	// trusted sender with an unknown operation all enter the same eligible rule.
	step2WaitForGitCursor(t, d, state, 102)
	d.stop(t)
	var issues, replies []string
	for _, run := range f.sofa.snapshot() {
		issues = append(issues, run.envs["ISSUE_NUMBER"])
	}
	for _, reply := range f.github.snapshot().replies {
		replies = append(replies, strconv.Itoa(reply.issue))
	}
	slices.Sort(issues)
	slices.Sort(replies)
	want := []string{"42", "43", "44"}
	if !slices.Equal(issues, want) || !slices.Equal(replies, want) || f.sofa.postAttemptCount() != 3 || f.github.snapshot().postAttempts != 3 {
		t.Fatalf("only the genuine bot echo should be filtered: sofa issues=%v GitHub replies=%v attempts=%d/%d want=%v", issues, replies, f.sofa.postAttemptCount(), f.github.snapshot().postAttempts, want)
	}
}

func testStep2LiveRetire(t *testing.T) {
	t.Parallel()
	f := newStep2Fixture(t)
	state := t.TempDir()
	opts := f.options(t)
	bootstrap := f.staticSofaSource(t)
	staticBytes := readFile(t, filepath.Join(bootstrap, "unit.nerv.hcl"))
	src := f.chainSource(t)
	original := readFile(t, src)
	barrier := make(chan struct{})
	registry := store.NewRegistry()
	if err := registry.Register("sqlite-barrier", func(ctx context.Context, dsn string) (store.Store, error) {
		st, err := local.OpenSQLiteStore(ctx, dsn)
		if err != nil {
			return nil, err
		}
		return &step2RecoveryBarrierStore{Store: st, ready: barrier}, nil
	}); err != nil {
		t.Fatal(err)
	}
	opts.StoreRegistry = registry
	d := startStep2Daemon(t, opts, state, "--db-driver=sqlite-barrier", "--dsn="+filepath.Join(state, "nerv.db"), "--config-dir="+bootstrap)
	select {
	case <-barrier:
	case <-d.done:
		step2SkipPending(t, d.result)
		t.Fatalf("daemon exited before startup barrier: %+v", d.result)
	case <-time.After(7 * time.Second):
		t.Fatal("initial SyncActive/Recover barrier was not reached")
	}
	active := step2WatchPath(state, "active", "chain")
	archived := step2WatchPath(state, "archived", "chain")
	requireAbsent(t, active)
	requireAbsent(t, archived)

	entry := requireJSON[watch.WatchEntry](t, step2Add(t, opts, state, src, "chain"), cli.ExitOK)
	step2RequireEntry(t, entry, "chain", store.UnitStatusActive, active)
	d.until(t, "hot-loaded collector polls run-207 while RUNNING", func() bool { return f.sofa.getCount(step2Run207) > 0 })
	if calls := f.sofa.snapshot(); len(calls) != 0 {
		t.Fatalf("RUNNING upstream dispatched %d successor(s)", len(calls))
	}
	f.sofa.holdSuccessorReceipt()
	f.sofa.succeedUpstream()
	select {
	case <-f.sofa.successorArrived:
	case <-time.After(7 * time.Second):
		t.Fatal("successor POST did not reach receipt barrier")
	}
	if got := step2FindWatch(t, step2List(t, opts, state), "chain"); got.Status != store.UnitStatusActive {
		t.Fatalf("watch archived before successor receipt: %+v", got)
	}
	f.sofa.releaseSuccessorReceipt()
	d.until(t, "retire commits the archive and the sibling action completes", func() bool {
		entry := step2FindWatch(t, step2List(t, opts, state), "chain")
		return entry.Status == store.UnitStatusArchived && filepath.Clean(entry.SourcePath) == archived && len(f.sofa.snapshot()) >= 2
	})
	d.stop(t)
	if string(readFile(t, filepath.Join(bootstrap, "unit.nerv.hcl"))) != string(staticBytes) {
		t.Fatal("static config bytes changed during retirement")
	}
	requireAbsent(t, step2WatchPath(state, "archived", "static"))
	st, err := local.OpenSQLiteStore(t.Context(), filepath.Join(state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	staticRecord, found, err := st.GetUnit(t.Context(), "static")
	_ = st.Close()
	if err != nil || !found || filepath.Clean(staticRecord.SourcePath) != filepath.Clean(bootstrap) {
		t.Fatalf("static retire mutated managed source boundary: record=%+v found=%v err=%v", staticRecord, found, err)
	}
	step2AssertArchived(t, f, state, active, archived, original, entry.PlanRevision)

	// A second daemon must still run its static collector while leaving the
	// archived managed collector detached, even though upstream is still SUCCEEDED.
	beforeReady, beforeUpstream := f.sofa.getCount("ready"), f.sofa.getCount(step2Run207)
	cold := startStep2Daemon(t, opts, state, "--config-dir="+bootstrap)
	cold.until(t, "static configuration resumes after restart", func() bool { return f.sofa.getCount("ready") > beforeReady })
	cold.stop(t)
	if f.sofa.getCount(step2Run207) != beforeUpstream {
		t.Fatal("cold daemon reattached the archived collector")
	}
	step2AssertArchived(t, f, state, active, archived, original, entry.PlanRevision)
}

func step2AssertArchived(t *testing.T, f *step2Fixture, state, active, archived string, original []byte, revision string) {
	t.Helper()
	entry := step2FindWatch(t, step2List(t, cli.Options{}, state), "chain")
	step2RequireEntry(t, entry, "chain", store.UnitStatusArchived, archived)
	if entry.PlanRevision != revision || entry.RetireReason != "chained_ok" || entry.ArchivedAt == nil || entry.ArchivedAt.IsZero() {
		t.Fatalf("archive did not record the successful retire rule: %+v", entry)
	}
	requireAbsent(t, active)
	if string(readFile(t, archived)) != string(original) {
		t.Fatal("archived rule differs from its original bytes")
	}
	calls := f.sofa.snapshot()
	got := make(map[string]string)
	for _, call := range calls {
		got[call.envs["UPSTREAM_RUN_ID"]] = call.plan
	}
	// Both units use the same reflex address, but each must keep its own
	// endpoint configuration, credential, plan and upstream event.
	want := map[string]string{step2Run207: "slice-208-plan", "ready": "static-plan"}
	if len(calls) != len(want) || !maps.Equal(got, want) || calls[0].id == calls[1].id {
		t.Fatalf("want one independent run per unit, got %+v", calls)
	}
}

func testStep2StorageAndValidation(t *testing.T) {
	t.Parallel()
	t.Run("fresh_registries", func(t *testing.T) {
		t.Parallel()
		if first := cli.DefaultStoreRegistry(); first == nil || first == cli.DefaultStoreRegistry() {
			t.Fatal("each CLI invocation needs its own store registry")
		}
		if first := cli.DefaultProviderRegistry(); first == nil || first == cli.DefaultProviderRegistry() {
			t.Fatal("each CLI invocation needs its own provider registry")
		}
	})
	t.Run("exit_codes", testStep2ExitCodes)
	t.Run("default_memory_daemon", testStep2MemoryDaemon)
	t.Run("dsn_and_duplicate_add", testStep2DSNAndDuplicate)
	t.Run("failed_unit_write", testStep2FailedUnitWrite)
}

func testStep2ExitCodes(t *testing.T) {
	t.Parallel()
	file := filepath.Join(configDir(t, minimalHCL), "unit.nerv.hcl")
	task := filepath.Join(configDir(t, taskHCL), "unit.nerv.hcl")
	fixturePlan(t, filepath.Dir(task), cli.DefaultStep1Registry(), true)
	for _, tc := range []struct {
		name     string
		args     []string
		code     int
		contains string
	}{
		{"watch_add_memory", []string{"watch", "add", file, "--db-driver=memory"}, 2, "memory"},
		{"watch_list_memory", []string{"watch", "list", "--db-driver=memory"}, 2, "memory"},
		{"watch_add_unknown", []string{"watch", "add", file, "--db-driver=postgres"}, 1, store.ErrDriverNotFound.Error()},
		{"watch_list_unknown", []string{"watch", "list", "--db-driver=postgres"}, 1, store.ErrDriverNotFound.Error()},
		{"server_unknown", []string{"server", "--dev", "--db-driver=postgres"}, 1, store.ErrDriverNotFound.Error()},
		{"server_without_dev", []string{"server"}, 2, "--dev"},
		{"watch_add_zero_args", []string{"watch", "add"}, 2, "accepts 1 arg"},
		{"watch_add_two_args", []string{"watch", "add", file, file}, 2, "accepts 1 arg"},
		{"watch_list_extra_arg", []string{"watch", "list", "extra"}, 2, "accepts no arguments"},
		{"server_extra_arg", []string{"server", "--dev", "extra"}, 2, "accepts no arguments"},
		{"watch_add_unknown_flag", []string{"watch", "add", file, "--wat"}, 2, "unknown flag"},
		{"bad_origin", []string{"server", "--dev", "--origin-id=bad--id"}, 2, "bad--id"},
		{"zero_watch_interval", []string{"server", "--dev", "--watch-sync-interval=0"}, 2, "watch-sync-interval"},
		{"zero_reminder_interval", []string{"server", "--dev", "--reminder-interval=0"}, 2, "reminder-interval"},
		{"task_requires_nib", []string{"watch", "add", task}, 2, "[NERV005]"},
		{"unsafe_watch_id", []string{"watch", "add", file, "--id=../escaped"}, 2, watch.ErrInvalidUnitID.Error()},
		{"missing_source_io", []string{"watch", "add", filepath.Join(filepath.Dir(file), "missing.nerv.hcl")}, 1, "missing.nerv.hcl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			state := t.TempDir()
			requireAbsent(t, filepath.Join(state, "watches"))
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			r := runCLI(ctx, cli.Options{}, append(slices.Clone(tc.args), "--state-dir="+state)...)
			step2SkipPending(t, r)
			r.requireError(t, tc.code)
			if !strings.Contains(r.stderr, tc.contains) {
				t.Fatalf("stderr %q does not contain %q", r.stderr, tc.contains)
			}
			for _, id := range []string{"unit", "escaped", "missing"} {
				requireAbsent(t, step2WatchPath(state, "active", id))
			}
			requireAbsent(t, filepath.Join(state, "escaped.nerv.hcl"))
		})
	}
}

func TestStep2CLI_ValidationDiagnosticIsRenderedOnce(t *testing.T) {
	state := t.TempDir()
	malformed := configDir(t, `provider "github" {`)
	r := runCLI(t.Context(), cli.Options{}, "watch", "add", filepath.Join(malformed, "unit.nerv.hcl"), "--state-dir="+state)
	step2SkipPending(t, r)
	r.requireError(t, cli.ExitUsageOrValidationError)
	if r.stdout != "" || strings.Count(r.stderr, "error:") != 1 {
		t.Fatalf("expected one diagnostic on stderr with no duplicate from Execute: stdout=%q stderr=%q", r.stdout, r.stderr)
	}
	requireAbsent(t, step2WatchPath(state, "active", "unit"))
}

func testStep2MemoryDaemon(t *testing.T) {
	t.Parallel()
	f := newStep2Fixture(t)
	state := t.TempDir()
	opts := f.options(t)
	d := startStep2Daemon(t, opts, state, "--db-driver=memory", "--config-dir="+f.staticSofaSource(t))
	d.until(t, "a real sofa poll with the memory driver", func() bool { return f.sofa.getCount("ready") > 0 })
	d.stop(t)
	err := filepath.WalkDir(state, func(path string, _ fs.DirEntry, err error) error {
		if err == nil && (strings.HasSuffix(path, ".db") || strings.Contains(filepath.Base(path), ".db-")) {
			return fmt.Errorf("memory daemon left a database file: %s", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func testStep2DSNAndDuplicate(t *testing.T) {
	t.Parallel()
	state := t.TempDir()
	dsn := filepath.Join(t.TempDir(), "custom.db")
	dbFlag := "--dsn=" + dsn
	const id = "shared"
	original := filepath.Join(configDir(t, minimalHCL), "unit.nerv.hcl")
	other := filepath.Join(configDir(t, minimalHCL+"\n# distinct bytes\n"), "unit.nerv.hcl")
	active := step2WatchPath(state, "active", id)
	requireAbsent(t, active)
	empty := step2List(t, cli.Options{}, state, dbFlag)
	if len(empty) != 0 {
		t.Fatalf("fresh database has watches: %+v", empty)
	}
	first := requireJSON[watch.WatchEntry](t, step2Add(t, cli.Options{}, state, original, id, dbFlag), cli.ExitOK)
	duplicate := runCLI(t.Context(), cli.Options{}, "watch", "add", other, "--state-dir="+state, "--id="+id, dbFlag)
	duplicate.requireError(t, cli.ExitUsageOrValidationError)
	if !strings.Contains(duplicate.stderr, watch.ErrWatchAlreadyExists.Error()) {
		t.Fatalf("duplicate add stderr: %q", duplicate.stderr)
	}
	matches := step2List(t, cli.Options{}, state, dbFlag)
	if got := step2OnlyWatch(t, matches); got.PlanRevision != first.PlanRevision || got.Status != store.UnitStatusActive {
		t.Fatalf("duplicate add replaced the first entry: %+v", got)
	}
	if string(readFile(t, active)) != minimalHCL {
		t.Fatal("duplicate add replaced the first source file")
	}
	if _, err := os.Stat(dsn); err != nil {
		t.Fatalf("explicit SQLite DSN was not used: %v", err)
	}
	requireAbsent(t, filepath.Join(state, "nerv.db"))
}

type step2RecoveryBarrierStore struct {
	store.Store
	once  sync.Once
	ready chan struct{}
}

func (s *step2RecoveryBarrierStore) ListActors(ctx context.Context, actorType string) ([]string, error) {
	actors, err := s.Store.ListActors(ctx, actorType)
	s.once.Do(func() { close(s.ready) })
	return actors, err
}

type step2FailingStore struct {
	store.Store
	writes, closes int
}

var errStep2UnitWrite = errors.New("fixture unit persistence failure")

func (s *step2FailingStore) UpsertUnit(context.Context, store.UnitRecord) error {
	s.writes++
	return errStep2UnitWrite
}

func (s *step2FailingStore) Close() error {
	s.closes++
	return s.Store.Close()
}

func testStep2FailedUnitWrite(t *testing.T) {
	t.Parallel()
	state := t.TempDir()
	source := filepath.Join(configDir(t, minimalHCL), "unit.nerv.hcl")
	active := step2WatchPath(state, "active", "unit")
	requireAbsent(t, active)
	st := &step2FailingStore{Store: store.NewMemStore()}
	reg := store.NewRegistry()
	if err := reg.Register("fixture", func(_ context.Context, dsn string) (store.Store, error) {
		if dsn != "fixture-dsn" {
			return nil, fmt.Errorf("wrong fixture DSN: %q", dsn)
		}
		return st, nil
	}); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t.Context(), cli.Options{StoreRegistry: reg}, "watch", "add", source,
		"--state-dir="+state, "--db-driver=fixture", "--dsn=fixture-dsn")
	step2SkipPending(t, r)
	r.requireError(t, cli.ExitRuntimeError)
	if !strings.Contains(r.stderr, errStep2UnitWrite.Error()) || st.writes != 1 || st.closes != 1 {
		t.Fatalf("failing driver was not used and closed once: writes=%d closes=%d stderr=%q", st.writes, st.closes, r.stderr)
	}
	requireAbsent(t, active)
	if got := step2List(t, cli.Options{}, state); len(got) != 0 {
		t.Fatalf("failed add exposed watches in SQLite: %+v", got)
	}
	// The rolled-back staging file and claim must also let a new process retry the ID.
	step2Add(t, cli.Options{}, state, source, "unit").requireCode(t, cli.ExitOK)
}

func testStep2SingleBinary(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(filepath.Join("..", "..", "cmd"))
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, entry.Name())
		}
	}
	if !slices.Equal(dirs, []string{"nerv"}) {
		t.Fatalf("cmd has %v; want only cmd/nerv", dirs)
	}
	for _, args := range [][]string{{"watch", "add"}, {"watch", "list"}, {"server"}} {
		cmd, _, err := cli.NewRootCmd(cli.Options{}).Find(args)
		if err != nil || cmd.CommandPath() != "nerv "+strings.Join(args, " ") || cmd.RunE == nil {
			t.Fatalf("nerv does not dispatch %v through its own command tree: %v", args, err)
		}
	}
}

// Only the explicit placeholder result is skipped. Argument, I/O, and provider
// failures from a real implementation must reach the normal assertions.
func step2SkipPending(t *testing.T, r result) {
	t.Helper()
	if r.code == cli.ExitRuntimeError && r.stdout == "" && r.stderr == step2Pending {
		// PENDING_IMPL: replace the Step 2 command placeholders with real CLI dispatch.
		t.Skip("pending implementation in next worker")
	}
}

func step2WatchPath(state, stage, id string) string {
	return filepath.Join(state, "watches", stage, id+lang.ConfigSuffix)
}

func step2Add(t *testing.T, opts cli.Options, state, source, id string, more ...string) result {
	t.Helper()
	r := runCLI(t.Context(), opts, append([]string{"watch", "add", source, "--id=" + id, "--state-dir=" + state, "--json"}, more...)...)
	step2SkipPending(t, r)
	return r
}

func step2List(t *testing.T, opts cli.Options, state string, more ...string) []watch.WatchEntry {
	t.Helper()
	r := runCLI(t.Context(), opts, append([]string{"watch", "list", "--state-dir=" + state, "--json"}, more...)...)
	step2SkipPending(t, r)
	r.requireCode(t, cli.ExitOK)
	var entries []watch.WatchEntry
	if err := json.Unmarshal([]byte(r.stdout), &entries); err != nil || entries == nil || r.stderr != "" {
		t.Fatalf("watch list must emit one non-null JSON array: stdout=%q stderr=%q decode=%v", r.stdout, r.stderr, err)
	}
	return entries
}

func step2OnlyWatch(t *testing.T, entries []watch.WatchEntry) watch.WatchEntry {
	t.Helper()
	if len(entries) != 1 {
		t.Fatalf("want one watch, got %+v", entries)
	}
	return entries[0]
}

func step2FindWatch(t *testing.T, entries []watch.WatchEntry, id string) watch.WatchEntry {
	t.Helper()
	var matches []watch.WatchEntry
	for _, entry := range entries {
		if entry.UnitID == id {
			matches = append(matches, entry)
		}
	}
	return step2OnlyWatch(t, matches)
}

func step2RequireEntry(t *testing.T, got watch.WatchEntry, id string, status store.UnitStatus, source string) {
	t.Helper()
	if got.UnitID != id || got.Status != status || filepath.Clean(got.SourcePath) != source || got.PlanRevision == "" || got.AuthzEpoch == 0 {
		t.Fatalf("watch entry %+v, want %s %s at %s with revision and epoch", got, id, status, source)
	}
}

// A fresh cli.Execute builds a fresh command tree and daemon on every start.
// Closing done publishes the buffers before any test goroutine reads them.
type step2Daemon struct {
	cancel context.CancelFunc
	done   chan struct{}
	result result
}

func startStep2Daemon(t *testing.T, opts cli.Options, state string, extra ...string) *step2Daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	d := &step2Daemon{cancel: cancel, done: make(chan struct{})}
	args := append([]string{"server", "--dev", "--state-dir=" + state,
		"--watch-sync-interval=25ms", "--reminder-interval=25ms",
		"--trusted-bot-id=" + step2Bot, "--origin-id=" + step2Origin}, extra...)
	go func() {
		defer close(d.done)
		d.result = runCLI(ctx, opts, args...)
	}()
	t.Cleanup(func() { d.join(t) })
	return d
}

func (d *step2Daemon) until(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(7 * time.Second) // The real host polls at a five-second default cadence.
	defer deadline.Stop()
	probe := time.NewTicker(20 * time.Millisecond)
	defer probe.Stop()
	for {
		select {
		case <-d.done:
			step2SkipPending(t, d.result)
			t.Fatalf("daemon exited before %s: %+v", description, d.result)
		case <-deadline.C:
			t.Fatalf("daemon did not reach %s", description)
		case <-probe.C:
			if ready() {
				return
			}
		}
	}
}

func (d *step2Daemon) join(t *testing.T) {
	t.Helper()
	d.cancel()
	deadline := time.NewTimer(11 * time.Second) // Allow the daemon's ten-second shutdown budget.
	defer deadline.Stop()
	select {
	case <-d.done:
	case <-deadline.C:
		t.Error("daemon did not stop after context cancellation")
	}
}

func (d *step2Daemon) stop(t *testing.T) {
	t.Helper()
	d.join(t)
	select {
	case <-d.done:
		step2SkipPending(t, d.result)
		d.result.requireCode(t, cli.ExitOK)
		for _, secret := range []string{step2GitAuth, step2SofAuth, step2StaticSofAuth} {
			if strings.Contains(d.result.stdout+d.result.stderr, secret) {
				t.Fatal("daemon CLI output leaked resolved credentials")
			}
		}
	default:
		t.FailNow()
	}
}

func step2CursorAtLeast(t *testing.T, state string, id int64) bool {
	t.Helper()
	st, err := local.OpenSQLiteStore(t.Context(), filepath.Join(state, "nerv.db"))
	if err != nil {
		return false
	}
	defer st.Close()
	cursor, found, err := st.LoadCursor(t.Context(), "intake:signal.github_issue_comment.incoming")
	if err != nil || !found {
		return false
	}
	var watermark struct {
		LastID int64 `json:"last_id"`
	}
	if json.Unmarshal([]byte(cursor), &watermark) != nil {
		return false
	}
	return watermark.LastID >= id
}

func step2WaitForGitCursor(t *testing.T, d *step2Daemon, state string, id int64) {
	t.Helper()
	db := filepath.Join(state, "nerv.db")
	if _, err := os.Stat(db); err != nil {
		t.Fatalf("watch add did not create the default SQLite file: %v", err)
	}
	st, err := local.OpenSQLiteStore(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	}()
	d.until(t, fmt.Sprintf("committed GitHub cursor for comment %d", id), func() bool {
		cursor, found, err := st.LoadCursor(t.Context(), "intake:signal.github_issue_comment.incoming")
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			return false
		}
		var watermark struct {
			LastID int64 `json:"last_id"`
		}
		if err := json.Unmarshal([]byte(cursor), &watermark); err != nil {
			t.Fatal(err)
		}
		return watermark.LastID >= id
	})
}

type step2Fixture struct {
	github *step2FakeGitHub
	sofa   *step2FakeSofa
}

func newStep2Fixture(t *testing.T) *step2Fixture {
	t.Helper()
	gh := &step2FakeGitHub{}
	sf := &step2FakeSofa{gets: make(map[string]int)}
	gh.server = httptest.NewServer(http.HandlerFunc(gh.serveHTTP))
	sf.server = httptest.NewServer(http.HandlerFunc(sf.serveHTTP))
	t.Cleanup(gh.server.Close)
	t.Cleanup(sf.server.Close)
	return &step2Fixture{github: gh, sofa: sf}
}

type step2Transport func(*http.Request) (*http.Response, error)

func (f step2Transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (f *step2Fixture) options(t *testing.T) cli.Options {
	t.Helper()
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"gh": step2GitAuth, "sf": step2SofAuth, "bootstrap": step2StaticSofAuth})
	if err != nil {
		t.Fatal(err)
	}
	transport := step2Transport(func(r *http.Request) (*http.Response, error) {
		if root := r.URL.Scheme + "://" + r.URL.Host; root != f.github.server.URL && root != f.sofa.server.URL {
			return nil, errors.New("unexpected non-fixture HTTP target")
		}
		clone := r.Clone(r.Context())
		clone.Header.Set("X-Nerv-Test-Transport", "injected")
		return f.github.server.Client().Transport.RoundTrip(clone)
	})
	return cli.Options{Secrets: secrets, HTTPClient: &http.Client{Transport: transport, Timeout: 2 * time.Second}, Now: func() time.Time { return step2Epoch }}
}

func step2Providers(t *testing.T, sp plugin.Provider) *plugin.Registry {
	t.Helper()
	reg := plugin.NewRegistry()
	for _, p := range []plugin.Provider{github.NewProvider(), sp} {
		if err := reg.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	return reg
}

func step2CompiledConfig(t *testing.T, source string) string {
	t.Helper()
	dir := configDir(t, source)
	schemas := lang.NewSchemaRegistry()
	if err := step2Providers(t, sofa.NewProvider()).RegisterSchemas(schemas); err != nil {
		t.Fatal(err)
	}
	fixturePlan(t, dir, schemas, false)
	return dir
}

func (f *step2Fixture) intakeSource(t *testing.T) string {
	t.Helper()
	plan := filepath.Join(t.TempDir(), "intake.sofaplan")
	writeFile(t, plan, []byte("intake-plan"))
	const source = `
provider "github" {
  base_url = %[1]q
  repo = "acme/nerv"
}
provider "sofa" {
  base_url = %[2]q
  token_ref = secret.sf.ref
}
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
}
reflex "sofa_new_run" "dispatch" {
  on = signal.github_issue_comment.incoming
  when = self.event.author_association == "MEMBER" && can(regex("@themachine fix", self.event.body))
  plan_file = %[3]q
  envs = { ISSUE_NUMBER = "${self.event.issue_number}${""}", REPO = "acme/nerv" }
}
reflex "github_comment_issue" "reply" {
  on = signal.github_issue_comment.incoming
  when = self.event.author_association == "MEMBER" && can(regex("@themachine fix", self.event.body))
  issue_number = self.event.issue_number
  body = %[4]q
  origin_id = %[5]q
  token_ref = secret.gh.ref
}
`
	dir := step2CompiledConfig(t, fmt.Sprintf(source, f.github.server.URL, f.sofa.server.URL, filepath.ToSlash(plan), step2Reply, step2Origin))
	return filepath.Join(dir, "unit.nerv.hcl")
}

func step2AssertIssueInterpolation(t *testing.T, source string) {
	t.Helper()
	schemas := lang.NewSchemaRegistry()
	if err := step2Providers(t, sofa.NewProvider()).RegisterSchemas(schemas); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := lang.CompileDir(t.Context(), filepath.Dir(source), schemas, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile interpolation fixture: %v\n%s", err, lang.FormatDiagnostics(diags))
	}
	evaluator, err := replay.NewExprEvaluator(plan)
	if err != nil {
		t.Fatal(err)
	}
	for _, issue := range []int{42, 43, 44} {
		attrs, evalErr := evaluator.EvalReflexAttrs("reflex.sofa_new_run.dispatch", replay.EvalContext{SelfEvent: map[string]any{"issue_number": issue}})
		if evalErr != nil || attrs["envs"].(map[string]any)["ISSUE_NUMBER"] != strconv.Itoa(issue) {
			t.Fatalf("evaluated ISSUE_NUMBER for issue %d: attrs=%#v err=%v", issue, attrs, evalErr)
		}
	}
}

func (f *step2Fixture) staticSofaSource(t *testing.T) string {
	t.Helper()
	plan := filepath.Join(t.TempDir(), "static.sofaplan")
	writeFile(t, plan, []byte("static-plan"))
	return step2CompiledConfig(t, fmt.Sprintf(`
nerv {
  retire "static_done" {
    on = signal.sofa_run_event.bootstrap
    when = self.event.status == "SUCCEEDED"
  }
}
signal "sofa_run_event" "bootstrap" {
  run_id = "ready"
  base_url = %[1]q
  token_ref = secret.sf.ref
}
reflex "sofa_new_run" "start_slice_208" {
  on = signal.sofa_run_event.bootstrap
  when = self.event.status == "SUCCEEDED"
  plan_file = %[2]q
  base_url = %[1]q
  token_ref = secret.bootstrap.ref
  envs = { UPSTREAM_RUN_ID = self.event.run_id }
}
`, f.sofa.server.URL, filepath.ToSlash(plan)))
}

func (f *step2Fixture) chainSource(t *testing.T) string {
	t.Helper()
	plan := filepath.Join(t.TempDir(), "slice-208.sofaplan")
	writeFile(t, plan, []byte("slice-208-plan"))
	const source = `
nerv {
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }
  retire "upstream_aborted" {
    on = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}
signal "sofa_run_event" "watch_207" {
  run_id = "run-207"
  base_url = %[1]q
  token_ref = secret.sf.ref
}
reflex "sofa_new_run" "start_slice_208" {
  on = signal.sofa_run_event.watch_207
  when = self.event.status == "SUCCEEDED"
  plan_file = %[2]q
  base_url = %[1]q
  token_ref = secret.sf.ref
  envs = { UPSTREAM_RUN_ID = self.event.run_id }
}
`
	return filepath.Join(step2CompiledConfig(t, fmt.Sprintf(source, f.sofa.server.URL, filepath.ToSlash(plan))), "unit.nerv.hcl")
}

// Assert against an independently observed causal ID instead of reconstructing
// the engine's internal ID format or merely accepting any non-empty run_id.
type step2ObservedSofa struct {
	plugin.Provider
	mu sync.Mutex
	op string
}

func (p *step2ObservedSofa) NewActionHandler(typ string, cfg []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	h, err := p.Provider.NewActionHandler(typ, cfg, deps)
	if err != nil {
		return nil, err
	}
	return &step2ObservedHandler{ActionHandler: h, provider: p}, nil
}

type step2ObservedHandler struct {
	plugin.ActionHandler
	provider *step2ObservedSofa
}

func (h *step2ObservedHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	if h.provider.op == "" {
		h.provider.op = req.Causal.OperationID
	}
	h.provider.mu.Unlock()
	return h.ActionHandler.Execute(ctx, req)
}

var step2Markers = regexp.MustCompile(`<!-- nerv:origin=test-intake nerv:op=[a-zA-Z0-9:._-]{1,128} -->$`)

func step2AssertIntake(t *testing.T, f *step2Fixture, p *step2ObservedSofa) {
	t.Helper()
	p.mu.Lock()
	op := p.op
	p.mu.Unlock()
	runs, gitLog := f.sofa.snapshot(), f.github.snapshot()
	replies := gitLog.replies
	if len(runs) != 1 || len(replies) != 1 || f.sofa.postAttemptCount() != 1 || gitLog.postAttempts != 1 {
		t.Fatalf("want exactly one sofa and GitHub POST attempt, got accepted=%d/%d attempts=%d/%d", len(runs), len(replies), f.sofa.postAttemptCount(), gitLog.postAttempts)
	}
	if op == "" || runs[0].id != sofa.DeriveRunID(op) || runs[0].plan != "intake-plan" ||
		!maps.Equal(runs[0].envs, map[string]string{"ISSUE_NUMBER": "42", "REPO": step2Repo}) {
		t.Fatalf("wrong sofa multipart order for operation %q: %+v", op, runs[0])
	}
	if replies[0].issue != 42 || !strings.HasPrefix(replies[0].body, step2Reply) || !step2Markers.MatchString(replies[0].body) {
		t.Fatalf("reply lacks command and dual markers on issue 42: %+v", replies[0])
	}
}

type step2GitPoll struct {
	since string
	ids   []int64
}

type step2GitReply struct {
	issue int
	body  string
}

type step2GitLog struct {
	polls        []step2GitPoll
	replies      []step2GitReply
	postAttempts int
}

type step2FakeGitHub struct {
	server       *httptest.Server
	mu           sync.Mutex
	feed         []github.IssueComment
	controls     bool
	coldSentinel bool
	log          step2GitLog
}

func (g *step2FakeGitHub) seed(comments ...github.IssueComment) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.feed = append(g.feed, comments...)
}

func (g *step2FakeGitHub) enableColdSentinel() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.coldSentinel = true
	g.feed = append(g.feed, g.comment(103, 99, "maintainer", "ordinary status update"))
}

func (g *step2FakeGitHub) enableControls() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.controls = true
}

func (g *step2FakeGitHub) comment(id int64, issue int, author, body string) github.IssueComment {
	stamp := step2Epoch.Add(time.Duration(id) * time.Second).Format(time.RFC3339)
	idURL := fmt.Sprintf("%s/repos/%s/issues/%d", g.server.URL, step2Repo, issue)
	userID := int64(71)
	if author == step2Bot {
		userID = 99
	}
	return github.IssueComment{ID: id, IssueURL: idURL, HTMLURL: fmt.Sprintf("%s#issuecomment-%d", idURL, id),
		Body: body, CreatedAt: stamp, UpdatedAt: stamp, User: github.CommentUser{Login: author, ID: userID}, AuthorAssociation: "MEMBER"}
}

func (g *step2FakeGitHub) snapshot() step2GitLog {
	g.mu.Lock()
	defer g.mu.Unlock()
	return step2GitLog{polls: slices.Clone(g.log.polls), replies: slices.Clone(g.log.replies), postAttempts: g.log.postAttempts}
}

func (g *step2FakeGitHub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		g.mu.Lock()
		g.log.postAttempts++
		g.mu.Unlock()
	}
	if !step2CheckAuth(w, r, step2GitAuth) {
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == step2Poll {
		g.mu.Lock()
		feed := slices.Clone(g.feed)
		poll := step2GitPoll{since: r.URL.Query().Get("since")}
		for _, comment := range feed {
			poll.ids = append(poll.ids, comment.ID)
		}
		g.log.polls = append(g.log.polls, poll)
		g.mu.Unlock()
		// Deliberately return the complete feed regardless of since, simulating
		// an upstream replay both during normal polling and after restart.
		step2JSON(w, http.StatusOK, feed)
		return
	}
	prefix := "/repos/" + step2Repo + "/issues/"
	path, hasPrefix := strings.CutPrefix(r.URL.Path, prefix)
	issueText, hasSuffix := strings.CutSuffix(path, "/comments")
	issue, err := strconv.Atoi(issueText)
	if r.Method != http.MethodPost || !hasPrefix || !hasSuffix || err != nil || issue <= 0 {
		http.NotFound(w, r)
		return
	}
	var reply struct {
		Body string `json:"body"`
	}
	if err := json.NewDecoder(r.Body).Decode(&reply); err != nil || reply.Body == "" {
		http.Error(w, "invalid reply JSON", http.StatusBadRequest)
		return
	}
	g.mu.Lock()
	id := int64(100 + len(g.log.replies)*10)
	created := g.comment(id, issue, step2Bot, reply.Body)
	g.log.replies = append(g.log.replies, step2GitReply{issue: issue, body: reply.Body})
	g.feed = append(g.feed, created)
	if g.controls && id == 100 {
		g.feed = append(g.feed,
			g.comment(101, 43, "other-maintainer", reply.Body),
			g.comment(102, 44, step2Bot, step2Reply+"\n<!-- nerv:origin="+step2Origin+" nerv:op=unregistered-op -->"),
		)
	}
	g.mu.Unlock()
	step2JSON(w, http.StatusCreated, created)
}

type step2SofaPost struct {
	id   string
	plan string
	envs map[string]string
}

type step2FakeSofa struct {
	server           *httptest.Server
	mu               sync.Mutex
	posts            []step2SofaPost
	postAttempts     int
	gets             map[string]int
	succeeded        bool
	holdReceipt      bool
	successorArrived chan struct{}
	releaseReceipt   chan struct{}
}

func (s *step2FakeSofa) snapshot() []step2SofaPost {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.posts)
}

func (s *step2FakeSofa) postAttemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.postAttempts
}

func (s *step2FakeSofa) getCount(run string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets[run]
}

func (s *step2FakeSofa) holdSuccessorReceipt() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holdReceipt = true
	s.successorArrived = make(chan struct{})
	s.releaseReceipt = make(chan struct{})
}
func (s *step2FakeSofa) releaseSuccessorReceipt() {
	s.mu.Lock()
	ch := s.releaseReceipt
	s.mu.Unlock()
	close(ch)
}

func (s *step2FakeSofa) succeedUpstream() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.succeeded = true
}

func (s *step2FakeSofa) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.mu.Lock()
		s.postAttempts++
		s.mu.Unlock()
	}
	if r.Method == http.MethodPost && r.URL.Path == step2Runs {
		s.create(w, r)
		return
	}
	if !step2CheckAuth(w, r, step2SofAuth) {
		return
	}
	id, ok := strings.CutPrefix(r.URL.Path, step2Runs+"/")
	if r.Method != http.MethodGet || !ok || id == "" {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	s.gets[id]++
	status, updated := "RUNNING", step2Epoch
	if (id == step2Run207 || id == "ready") && s.succeeded {
		status, updated = "SUCCEEDED", step2Epoch.Add(time.Second)
	}
	known := id == "ready" || id == step2Run207 || slices.ContainsFunc(s.posts, func(post step2SofaPost) bool { return post.id == id })
	s.mu.Unlock()
	if !known {
		http.NotFound(w, r)
		return
	}
	step2JSON(w, http.StatusOK, sofa.RunInfo{RunID: id, Status: status, UpdatedAt: updated})
}

func (s *step2FakeSofa) create(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(4096); err != nil {
		http.Error(w, "expected multipart plan upload", http.StatusBadRequest)
		return
	}
	defer func() { _ = r.MultipartForm.RemoveAll() }()
	id := r.FormValue("run_id")
	var envs map[string]string
	if id == "" || json.Unmarshal([]byte(r.FormValue("envs")), &envs) != nil {
		http.Error(w, "invalid run_id or envs", http.StatusBadRequest)
		return
	}
	token := step2SofAuth
	if envs["UPSTREAM_RUN_ID"] == "ready" {
		token = step2StaticSofAuth
	}
	if !step2CheckAuth(w, r, token) {
		return
	}
	plan, _, err := r.FormFile("plan")
	if err != nil {
		http.Error(w, "missing plan upload", http.StatusBadRequest)
		return
	}
	defer func() { _ = plan.Close() }()
	bytes, err := io.ReadAll(plan)
	if err != nil {
		http.Error(w, "could not read plan", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	duplicate := slices.ContainsFunc(s.posts, func(post step2SofaPost) bool { return post.id == id })
	s.posts = append(s.posts, step2SofaPost{id: id, plan: string(bytes), envs: envs})
	hold := s.holdReceipt && envs["UPSTREAM_RUN_ID"] == step2Run207
	arrived, release := s.successorArrived, s.releaseReceipt
	s.mu.Unlock()
	if hold {
		close(arrived)
		<-release
	}
	if duplicate {
		w.WriteHeader(http.StatusConflict)
		return
	}
	step2JSON(w, http.StatusCreated, sofa.RunInfo{RunID: id, Status: "RUNNING", UpdatedAt: step2Epoch})
}

func step2CheckAuth(w http.ResponseWriter, r *http.Request, token string) bool {
	if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Nerv-Test-Transport") != "injected" {
		http.Error(w, "missing runtime HTTP client or resolved fixture credential", http.StatusUnauthorized)
		return false
	}
	return true
}

func step2JSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
