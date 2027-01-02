package cli_test

// Probe 1: FullLoop drives issue intake, echo rejection, out-of-order gate inputs, and retirement.
// Probe 2: Conflict409 observes the aborted CAS, rejects self-approval, and removes a label at the detail read.
// Probe 3: OutcomeLost502 checks durable reflex phases and write counts across both restart paths.
// Probe 4: DatabaseAgnosticMemory runs the merge path in memory and checks no-nib CLI validation.
// Probe 5: The enclosing race run and full quality gate check repository-wide acceptance.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
)

const (
	step3Repo      = "acme/nerv"
	step3RepoPath  = "/repos/" + step3Repo
	step3Runs      = "/api/v1/runs"
	step3Bot       = "nerv-bot"
	step3Author    = "sofa-bot"
	step3Reviewer  = "reviewer-a"
	step3GitToken  = "step3-github-fixture"
	step3SofaToken = "step3-sofa-fixture"
	step3Command   = "@themachine fix"
	step3Reply     = "Queued: " + step3Command
	step3Label     = "非关键路径"
	step3Unit      = "factory"
	step3PlanBytes = "step3-fixture-plan"
)

var step3Epoch = time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

func TestStep3Factory_FullLoop_IssueToCASMergeAndRetire(t *testing.T) {
	t.Parallel()
	f := newStep3Fixture(t)
	src := f.source(t, true)
	dir := filepath.Dir(src)
	// Offline commands use their Step 1 schemas by default. Supply the same
	// production provider schemas that watch add and server assemble themselves.
	offline := f.opts
	offline.Registry = lang.NewSchemaRegistry()
	if err := cli.DefaultProviderRegistry().RegisterSchemas(offline.Registry); err != nil {
		t.Fatal(err)
	}
	requireValid(t, runCLI(t.Context(), offline, "validate", dir, "--json"))
	planPath := filepath.Join(t.TempDir(), "factory.nervplan")
	requirePlan(t, runCLI(t.Context(), offline, "plan", dir, "--out", planPath, "--json"), planPath, false)
	f.add(t, src)
	st := f.openSQLite(t)
	f.github.addComment(1, "maintainer", step3Command)
	intake := f.opts
	intake.Now = func() time.Time { return step3Epoch }
	d := f.start(t, intake, "sqlite")
	step3Until(t, d, "the trusted reply to round-trip through the issue poller", func() bool {
		return step3IssueCursor(t, st) >= 2
	})
	f.assertIntake(t, st)
	runID := f.sofa.completeRun(t)
	f.github.openDeliveryPR()
	step3Until(t, d, "sofa completion recorded by the delivery collector", func() bool {
		return step3SofaCompleted(t, st, runID)
	})

	// Each release follows a committed GateActor slot, so scheduling of the
	// three collectors cannot accidentally turn this into an in-order test.
	step3Until(t, d, "independent review before checks or PR state", func() bool {
		return step3Gate(t, st, 42, "verdict") == `"APPROVED"`
	})
	if step3Gate(t, st, 42, "checks") != "" || step3Gate(t, st, 42, "head") != "" {
		t.Fatal("checks or PR state reached the gate before review")
	}
	f.github.requireMerges(t, 42, false)
	f.github.changePR(42, func(p *step3PR) { p.green = true })
	step3Until(t, d, "successful checks before PR state", func() bool {
		return step3Gate(t, st, 42, "checks") == `"success"`
	})
	if step3Gate(t, st, 42, "head") != "" {
		t.Fatal("PR state reached the gate before both reviews and checks")
	}
	f.github.requireMerges(t, 42, false)
	f.github.changePR(42, func(p *step3PR) { p.listAll = true })

	archived := step2WatchPath(f.state, "archived", step3Unit)
	step3Until(t, d, "the watch to retire and archive", func() bool {
		rec, found, err := st.GetUnit(t.Context(), step3Unit)
		if err != nil {
			t.Fatal(err)
		}
		return found && rec.Status == store.UnitStatusArchived && rec.RetireReason == "merged" && rec.SourcePath == archived
	})
	d.stop(t)
	f.github.requireMerges(t, 42, true, step3Merge{"sha-v1", "squash"})
	f.assertIntake(t, st)
	requireAbsent(t, step2WatchPath(f.state, "active", step3Unit))
	if got, want := string(readFile(t, archived)), string(readFile(t, src)); got != want {
		t.Fatal("archived watch source changed")
	}
}

func TestStep3Factory_Conflict409_AntiSelfApproval_AndVerifyLabels(t *testing.T) {
	t.Parallel()
	f := newStep3Fixture(t)
	f.add(t, f.source(t, false))
	st := f.openSQLite(t)
	p := step3ReadyPR("sha-v1")
	p.fault = http.StatusConflict
	f.github.putPR(42, p)
	d := f.start(t, f.opts, "sqlite")
	step3WaitPhase(t, d, st, 42, reflexdomain.PhaseAborted, "sha-v1")
	f.github.requireMerges(t, 42, false, step3Merge{"sha-v1", "squash"})
	step3Until(t, d, "the gate to see sha-v2 with passing checks and only self-approval", func() bool {
		return step3Gate(t, st, 42, "head") == `"sha-v2"` &&
			step3Gate(t, st, 42, "checks_head") == `"sha-v2"` &&
			step3Gate(t, st, 42, "checks") == `"success"` &&
			step3Gate(t, st, 42, "review_head") == `"sha-v2"` &&
			step3Gate(t, st, 42, "verdict") != ""
	})
	if got := step3Gate(t, st, 42, "verdict"); got != `"PENDING"` {
		t.Fatalf("review verdict after author approval = %s, want PENDING", got)
	}
	f.github.requireMerges(t, 42, false, step3Merge{"sha-v1", "squash"})
	f.github.changePR(42, func(p *step3PR) { p.approve(step3Reviewer) })
	step3WaitPhase(t, d, st, 42, reflexdomain.PhaseSucceeded, "sha-v2")
	f.github.requireMerges(t, 42, true, step3Merge{"sha-v1", "squash"}, step3Merge{"sha-v2", "squash"})
	if old := step3MergeState(t, st, 42, "sha-v1"); old.Phase != reflexdomain.PhaseAborted {
		t.Fatalf("sha-v1 should stay aborted after sha-v2 succeeds: %+v", old)
	}

	p = step3ReadyPR("sha-43")
	p.stripLabelOnDetail = true
	f.github.putPR(43, p)
	step3WaitPhase(t, d, st, 43, reflexdomain.PhaseAborted, "sha-43")
	d.stop(t)
	if got := f.github.detailReads(43); got != 1 {
		t.Fatalf("PR #43 authority reads = %d, want exactly one with the label removed", got)
	}
	f.github.requireMerges(t, 43, false)
	f.github.requireMerges(t, 42, true, step3Merge{"sha-v1", "squash"}, step3Merge{"sha-v2", "squash"})
}

func TestStep3Factory_OutcomeLost502_ReconcileAndColdRestart_ZeroDoubleMerge(t *testing.T) {
	t.Parallel()
	t.Run("live_then_restart", func(t *testing.T) {
		t.Parallel()
		f, st := step3LostMergeFixture(t, 99, "sha-99")
		d := f.start(t, f.opts, "sqlite")
		inFlight := step3WaitPhase(t, d, st, 99, reflexdomain.PhaseReconciling, "sha-99")
		f.github.requireMerges(t, 99, true, step3Merge{"sha-99", "squash"})
		succeeded := step3WaitPhase(t, d, st, 99, reflexdomain.PhaseSucceeded, "sha-99")
		if succeeded.OperationID != inFlight.OperationID || succeeded.RemoteRef != "github.github_merge_pr:acme/nerv#99:sha-99" {
			t.Fatalf("reconciled operation = %+v, initial operation = %+v", succeeded, inFlight)
		}
		d.stop(t)
		f.requireRecoveryIO(t, 99, "sha-99", 2)
		cold := f.restartAndPoll(t)
		persisted := step3WaitPhase(t, cold, st, 99, reflexdomain.PhaseSucceeded, "sha-99")
		cold.stop(t)
		if persisted.OperationID != succeeded.OperationID {
			t.Fatalf("restart changed operation: %q to %q", succeeded.OperationID, persisted.OperationID)
		}
		f.requireRecoveryIO(t, 99, "sha-99", 2)
	})
	t.Run("restart_before_reconcile", func(t *testing.T) {
		t.Parallel()
		f, st := step3LostMergeFixture(t, 100, "sha-100")
		// Freeze the first process's clock so its durable retry cannot become
		// due before shutdown, even if the test is descheduled at the cut.
		before := f.opts
		before.Now = func() time.Time { return step3Epoch }
		d := f.start(t, before, "sqlite")
		inFlight := step3WaitPhase(t, d, st, 100, reflexdomain.PhaseReconciling, "sha-100")
		d.stop(t)
		if inFlight.RemoteRef != "" {
			t.Fatalf("lost response unexpectedly persisted a remote ref: %q", inFlight.RemoteRef)
		}
		f.requireRecoveryIO(t, 100, "sha-100", 1)
		cold := f.restartAndPoll(t)
		manual := step3WaitPhase(t, cold, st, 100, reflexdomain.PhaseManualReview, "sha-100")
		cold.stop(t)
		if manual.OperationID != inFlight.OperationID || manual.RemoteRef != "" {
			t.Fatalf("cold recovery changed the operation or invented a remote ref: %+v", manual)
		}
		f.requireRecoveryIO(t, 100, "sha-100", 1)
	})
}

func TestStep3Factory_DatabaseAgnosticMemory_AndNoNibFailClosed(t *testing.T) {
	t.Parallel()
	f := newStep3Fixture(t)
	step3AssertNoNib(t, f.opts)
	src := f.source(t, false)
	f.github.putPR(42, step3ReadyPR("sha-v1"))
	d := f.start(t, f.opts, "memory", "--config-dir="+filepath.Dir(src))
	step3Until(t, d, "CAS merge using the memory driver", func() bool { return f.github.isMerged(42) })
	d.stop(t)
	f.github.requireMerges(t, 42, true, step3Merge{"sha-v1", "squash"})
	for _, dir := range []string{f.state, filepath.Dir(src)} {
		if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && !entry.IsDir() && strings.HasSuffix(entry.Name(), ".db") {
				return fmt.Errorf("memory driver created SQLite file %s", path)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func step3AssertNoNib(t *testing.T, opts cli.Options) {
	t.Helper()
	taskDir := configDir(t, taskHCL)
	requireRejected(t, runCLI(t.Context(), opts, "validate", taskDir, "--json"), "validate", "nib")
	r := step2Add(t, opts, filepath.Join(t.TempDir(), ".nerv"), filepath.Join(taskDir, "unit.nerv.hcl"), "offload")
	r.requireCode(t, cli.ExitUsageOrValidationError)
	if !strings.Contains(r.stderr, "nib") {
		t.Fatalf("watch add should identify the missing nib adapter: %q", r.stderr)
	}
}

func step3LostMergeFixture(t *testing.T, number int, sha string) (*step3Fixture, store.Store) {
	t.Helper()
	f := newStep3Fixture(t)
	f.add(t, f.source(t, false))
	p := step3ReadyPR(sha)
	p.fault = http.StatusBadGateway
	f.github.putPR(number, p)
	return f, f.openSQLite(t)
}

func (f *step3Fixture) requireRecoveryIO(t *testing.T, number int, sha string, wantReads int) {
	t.Helper()
	f.github.requireMerges(t, number, true, step3Merge{sha, "squash"})
	if got := f.github.detailReads(number); got != wantReads {
		t.Fatalf("PR #%d authority reads = %d, want %d", number, got, wantReads)
	}
}

// Observe committed state through the real store without writing to actors.
func step3Gate(t *testing.T, st store.Store, number int, slot string) string {
	t.Helper()
	const address = "gate.pr_auto_merge"
	id := fmt.Sprintf("%d:%s|%d:%s|%d", len(step3Unit), step3Unit, len(address), address, number)
	sm, err := st.StateManager("gate", id)
	if err != nil {
		t.Fatal(err)
	}
	var state gatedomain.GateState
	if err := sm.Get(t.Context(), gategen.KeyGateDomainState, &state); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		t.Fatal(err)
	}
	return string(state.Slots[slot].ValueJSON)
}

func step3WaitPhase(t *testing.T, d *step3Daemon, st store.Store, number int, phase reflexdomain.ReflexPhase, sha string) reflexdomain.ReflexState {
	t.Helper()
	var state reflexdomain.ReflexState
	step3Until(t, d, fmt.Sprintf("PR #%d merge %s at %s", number, phase, sha), func() bool {
		state = step3MergeState(t, st, number, sha)
		return state.Phase == phase && state.OperationID != ""
	})
	return state
}

func step3MergeState(t *testing.T, st store.Store, number int, sha string) reflexdomain.ReflexState {
	t.Helper()
	// A new rising edge gets its own reflex actor. Select the durable record
	// by the action's resource and expected head, not by its trigger suffix.
	ids, err := st.ListActors(t.Context(), "reflex")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		sm, err := st.StateManager("reflex", id)
		if err != nil {
			t.Fatal(err)
		}
		var p reflexgen.PersistedReflexDomain
		err = sm.Get(t.Context(), reflexgen.KeyReflexDomainState, &p)
		if errors.Is(err, actorrt.ErrStateNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if p.ActionSpec.ActionType != "github_merge_pr" || p.ActionSpec.Causal.ResourceKey != strconv.Itoa(number) {
			continue
		}
		var payload struct {
			SHA string `json:"expected_head_sha"`
		}
		if err := json.Unmarshal(p.ActionSpec.PayloadJSON, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.SHA == sha {
			return p.State
		}
	}
	return reflexdomain.ReflexState{}
}

func step3IssueCursor(t *testing.T, st store.Store) int64 {
	t.Helper()
	raw, found, err := st.LoadCursor(t.Context(), step3Unit+":signal.github_issue_comment.command")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return 0
	}
	var cursor struct {
		LastID int64 `json:"last_id"`
	}
	if err := json.Unmarshal([]byte(raw), &cursor); err != nil {
		t.Fatal(err)
	}
	return cursor.LastID
}

func step3Until(t *testing.T, d *step3Daemon, condition string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(2400 * time.Millisecond)
	defer deadline.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		if ready() {
			return
		}
		select {
		case <-d.done:
			t.Fatalf("daemon exited before %s: %+v", condition, d.result)
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", condition)
		case <-poll.C:
		}
	}
}

type step3Fixture struct {
	github *fakeGitHubServer
	sofa   *fakeSofaServer
	state  string
	opts   cli.Options
}

func newStep3Fixture(t *testing.T) *step3Fixture {
	t.Helper()
	gh := &fakeGitHubServer{prs: make(map[int]*step3PR), calls: make(map[string]int)}
	sf := &fakeSofaServer{runs: make(map[string]sofa.RunInfo)}
	gh.server = httptest.NewServer(http.HandlerFunc(gh.serveHTTP))
	sf.server = httptest.NewServer(http.HandlerFunc(sf.serveHTTP))
	t.Cleanup(gh.server.Close)
	t.Cleanup(sf.server.Close)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"gh": step3GitToken, "sf": step3SofaToken})
	if err != nil {
		t.Fatal(err)
	}
	transport := step2Transport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Scheme + "://" + r.URL.Host {
		case gh.server.URL, sf.server.URL:
			clone := r.Clone(r.Context())
			clone.Header.Set("X-Nerv-Test-Transport", "injected")
			return gh.server.Client().Transport.RoundTrip(clone)
		default:
			return nil, fmt.Errorf("unexpected HTTP target %s", r.URL.Host)
		}
	})
	return &step3Fixture{github: gh, sofa: sf, state: filepath.Join(t.TempDir(), ".nerv"), opts: cli.Options{
		Secrets: secrets, HTTPClient: &http.Client{Transport: transport, Timeout: time.Second},
	}}
}

type step3Daemon struct {
	cancel context.CancelFunc
	done   chan struct{}
	result result
}

func (d *step3Daemon) join(t *testing.T) bool {
	t.Helper()
	d.cancel()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	select {
	case <-d.done:
		return true
	case <-deadline.C:
		t.Error("factory daemon did not stop after context cancellation")
		return false
	}
}

func (d *step3Daemon) stop(t *testing.T) {
	t.Helper()
	if !d.join(t) {
		t.FailNow()
	}
	d.result.requireCode(t, cli.ExitOK)
}

func (f *step3Fixture) start(t *testing.T, opts cli.Options, driver string, extra ...string) *step3Daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	d := &step3Daemon{cancel: cancel, done: make(chan struct{})}
	args := append([]string{"server", "--dev", "--state-dir=" + f.state, "--db-driver=" + driver,
		"--watch-sync-interval=50ms", "--reminder-interval=50ms", "--trusted-bot-id=" + step3Bot, "--origin-id=step3",
	}, extra...)
	go func() {
		defer close(d.done)
		d.result = runCLI(ctx, opts, args...)
	}()
	t.Cleanup(func() { d.join(t) })
	return d
}

func (f *step3Fixture) restartAndPoll(t *testing.T) *step3Daemon {
	t.Helper()
	before := f.github.listAllCalls()
	d := f.start(t, f.opts, "sqlite")
	step3Until(t, d, "a fresh daemon to poll the unchanged PR listing twice", func() bool {
		return f.github.listAllCalls() >= before+2
	})
	return d
}

func (f *step3Fixture) add(t *testing.T, src string) {
	t.Helper()
	step2Add(t, f.opts, f.state, src, step3Unit, "--db-driver=sqlite").requireCode(t, cli.ExitOK)
}

func (f *step3Fixture) openSQLite(t *testing.T) store.Store {
	t.Helper()
	st, err := cli.DefaultStoreRegistry().Open(t.Context(), "sqlite", filepath.Join(f.state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	return st
}

func (f *step3Fixture) source(t *testing.T, intake bool) string {
	t.Helper()
	source := fmt.Sprintf(step3MergeHCL, f.github.server.URL)
	if intake {
		plan := filepath.Join(t.TempDir(), "intake.sofaplan")
		writeFile(t, plan, []byte(step3PlanBytes))
		source += fmt.Sprintf(step3IntakeHCL, f.github.server.URL, f.sofa.server.URL, filepath.ToSlash(plan))
	}
	return filepath.Join(configDir(t, source), "unit.nerv.hcl")
}

func (f *step3Fixture) assertIntake(t *testing.T, st store.Store) {
	t.Helper()
	calls, runs := f.sofa.snapshot()
	if calls != 1 || len(runs) != 1 {
		t.Fatalf("sofa run attempts = %d, persisted remote runs = %v, want one of each", calls, runs)
	}
	f.github.mu.Lock()
	replies := slices.Clone(f.github.comments)
	posts := f.github.calls["POST /issues/1/comments"]
	f.github.mu.Unlock()
	if posts != 1 || len(replies) != 2 {
		t.Fatalf("issue comment POSTs = %d, feed = %+v; want original and exactly one reply", posts, replies)
	}
	origin, op, ok := plugin.ExtractMarkers(replies[1].Body)
	if !ok || origin != "step3" || op == "" || !strings.HasPrefix(replies[1].Body, step3Reply) || replies[1].User.Login != step3Bot {
		t.Fatalf("invalid trusted dual-marker reply: %+v", replies[1])
	}
	if got := step3IssueCursor(t, st); got != replies[1].ID {
		t.Fatalf("issue collector cursor = %d, want the echoed reply ID %d", got, replies[1].ID)
	}
}

func step3SofaCompleted(t *testing.T, st store.Store, runID string) bool {
	t.Helper()
	raw, found, err := st.LoadCursor(t.Context(), step3Unit+":signal.sofa_run_event.delivery")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return false
	}
	var cursor struct {
		Seen map[string]string `json:"seen"`
	}
	if err := json.Unmarshal([]byte(raw), &cursor); err != nil {
		t.Fatal(err)
	}
	return strings.HasPrefix(cursor.Seen[runID], "SUCCEEDED|")
}

func (g *fakeGitHubServer) openDeliveryPR() {
	// The finished run opens the PR with an independent review already visible.
	// CI and the state listing remain unavailable until the test releases them.
	p := step3ReadyPR("sha-v1")
	p.green, p.listAll = false, false
	g.putPR(42, p)
}

const step3MergeHCL = `
signal "github_pr_state" "pr" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "50ms"
}
signal "github_checks_rollup" "ci" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "50ms"
}
signal "github_pr_review" "review" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "50ms"
}
gate "pr_auto_merge" {
  key_by = number
  on "pr" {
    from = signal.github_pr_state.pr
    key = self.event.pr_number
  }
  on "ci" {
    from = signal.github_checks_rollup.ci
    key = self.event.pr_number
  }
  on "review" {
    from = signal.github_pr_review.review
    key = self.event.pr_number
  }
  merge {
    open = latest_by_revision(on.pr.revision, on.pr.state == "open" && !on.pr.draft)
    head = latest_by_revision(on.pr.revision, on.pr.head_sha)
    labeled = latest_by_revision(on.pr.revision, contains(on.pr.labels, "非关键路径"))
    checks_head = latest_by_revision(on.ci.revision, on.ci.head_sha)
    checks = latest_by_revision(on.ci.revision, on.ci.conclusion)
    review_head = latest_by_revision(on.review.revision, on.review.head_sha)
    verdict = latest_by_revision(on.review.revision, on.review.verdict)
  }
  derived {
    ready = open == true && labeled == true && head != null && checks_head == head && checks == "success" && review_head == head && verdict == "APPROVED"
  }
}
reflex "github_merge_pr" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.head]
  }
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  pr_number = self.key
  expected_head_sha = gate.pr_auto_merge.head
  merge_method = "squash"
  verify_labels = ["非关键路径"]
}
`

const step3IntakeHCL = `
signal "github_issue_comment" "command" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "50ms"
}
signal "sofa_run_event" "delivery" {
  base_url = %[2]q
  token_ref = secret.sf.ref
  poll_interval = "50ms"
}
reflex "sofa_new_run" "dispatch" {
  on = signal.github_issue_comment.command
  when = self.event.author_association == "MEMBER" && can(regex("@themachine fix", self.event.body))
  base_url = %[2]q
  token_ref = secret.sf.ref
  plan_file = %[3]q
  envs = { ISSUE_NUMBER = "${self.event.issue_number}${""}", REPO = "acme/nerv" }
}
reflex "github_comment_issue" "reply" {
  on = signal.github_issue_comment.command
  when = self.event.author_association == "MEMBER" && can(regex("@themachine fix", self.event.body))
  issue_number = self.event.issue_number
  body = "Queued: @themachine fix"
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  origin_id = "step3"
}
nerv {
  retire "merged" {
    on = reflex.github_merge_pr.merge.succeeded
  }
}
`

type step3Merge struct {
	SHA    string `json:"sha"`
	Method string `json:"merge_method"`
}

type step3PR struct {
	sha, label         string
	updatedAt          time.Time
	green, listAll     bool
	stripLabelOnDetail bool
	merged             bool
	fault              int
	reviews            []map[string]any
	merges             []step3Merge
}

func step3ReadyPR(sha string) step3PR {
	p := step3PR{sha: sha, label: step3Label, updatedAt: step3Epoch, green: true, listAll: true}
	p.approve(step3Reviewer)
	return p
}

func (p *step3PR) approve(login string) {
	p.reviews = append(p.reviews, map[string]any{
		"id": len(p.reviews) + 1, "state": "APPROVED", "commit_id": p.sha,
		"submitted_at": p.updatedAt, "user": map[string]string{"login": login},
	})
}

func (p *step3PR) wire(number int) map[string]any {
	labels := []map[string]string{}
	if p.label != "" {
		labels = append(labels, map[string]string{"name": p.label})
	}
	state := "open"
	var mergedAt *time.Time
	if p.merged {
		state = "closed"
		mergedAt = &p.updatedAt
	}
	return map[string]any{
		"number": number, "state": state, "merged_at": mergedAt, "draft": false,
		"labels": labels, "updated_at": p.updatedAt, "user": map[string]string{"login": step3Author},
		"head": map[string]string{"sha": p.sha, "ref": "sofa/fix"}, "base": map[string]string{"ref": "main"},
	}
}

type fakeGitHubServer struct {
	server   *httptest.Server
	mu       sync.Mutex
	prs      map[int]*step3PR
	comments []github.IssueComment
	calls    map[string]int
}

func (g *fakeGitHubServer) putPR(number int, p step3PR) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.prs[number] = &p
}

func (g *fakeGitHubServer) changePR(number int, change func(*step3PR)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	change(g.prs[number])
}

func (g *fakeGitHubServer) isMerged(number int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.prs[number].merged
}

func (g *fakeGitHubServer) requireMerges(t *testing.T, number int, merged bool, want ...step3Merge) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.prs[number]
	attempts := g.calls[fmt.Sprintf("PUT /pulls/%d/merge", number)]
	if attempts != len(want) || !slices.Equal(p.merges, want) || p.merged != merged {
		t.Fatalf("PR #%d = %d PUT attempts, bodies %+v, merged %v; want %d, %+v, %v",
			number, attempts, p.merges, p.merged, len(want), want, merged)
	}
}

func (g *fakeGitHubServer) detailReads(number int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls[fmt.Sprintf("GET /pulls/%d", number)]
}

func (g *fakeGitHubServer) listAllCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls["GET /pulls?state=all"]
}

func (g *fakeGitHubServer) addComment(id int64, author, body string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.createComment(1, id, author, body)
}

func (g *fakeGitHubServer) createComment(issue int, id int64, author, body string) github.IssueComment {
	issueURL := fmt.Sprintf("%s%s/issues/%d", g.server.URL, step3RepoPath, issue)
	stamp := step3Epoch.Add(time.Duration(id) * time.Second).Format(time.RFC3339)
	comment := github.IssueComment{
		ID: id, IssueURL: issueURL, HTMLURL: fmt.Sprintf("%s#issuecomment-%d", issueURL, id),
		Body: body, User: github.CommentUser{ID: id + 100, Login: author}, AuthorAssociation: "MEMBER",
		CreatedAt: stamp, UpdatedAt: stamp,
	}
	g.comments = append(g.comments, comment)
	return comment
}

func (g *fakeGitHubServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	path, ok := strings.CutPrefix(r.URL.Path, step3RepoPath+"/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	call := r.Method + " /" + path
	if path == "pulls" {
		call += "?state=" + r.URL.Query().Get("state")
	}
	g.calls[call]++
	if !step2CheckAuth(w, r, step3GitToken) {
		return
	}
	parts := strings.Split(path, "/")
	switch parts[0] {
	case "issues":
		g.issues(w, r, parts)
	case "pulls":
		g.pulls(w, r, parts)
	case "commits":
		g.checks(w, r, parts)
	default:
		http.NotFound(w, r)
	}
}

func (g *fakeGitHubServer) issues(w http.ResponseWriter, r *http.Request, parts []string) {
	if r.Method == http.MethodGet && len(parts) == 2 && parts[1] == "comments" {
		// Replay the entire feed, including the trusted driver's own reply.
		step2JSON(w, http.StatusOK, g.comments)
		return
	}
	if len(parts) != 3 || parts[2] != "comments" {
		http.NotFound(w, r)
		return
	}
	issue, err := strconv.Atoi(parts[1])
	if err != nil || issue <= 0 {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		comments := []github.IssueComment{}
		for _, comment := range g.comments {
			if strings.HasSuffix(comment.IssueURL, "/issues/"+parts[1]) {
				comments = append(comments, comment)
			}
		}
		step2JSON(w, http.StatusOK, comments)
	case http.MethodPost:
		var request struct {
			Body string `json:"body"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Body == "" {
			http.Error(w, "invalid comment", http.StatusBadRequest)
			return
		}
		created := g.createComment(issue, int64(len(g.comments)+1), step3Bot, request.Body)
		step2JSON(w, http.StatusCreated, created)
	default:
		http.NotFound(w, r)
	}
}

func (g *fakeGitHubServer) pulls(w http.ResponseWriter, r *http.Request, parts []string) {
	if len(parts) == 1 && r.Method == http.MethodGet {
		g.listPulls(w, r)
		return
	}
	if len(parts) < 2 {
		http.NotFound(w, r)
		return
	}
	number, err := strconv.Atoi(parts[1])
	p, found := g.prs[number]
	if err != nil || !found {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodGet && len(parts) == 2:
		if p.stripLabelOnDetail {
			p.stripLabelOnDetail = false
			p.label = ""
			p.updatedAt = p.updatedAt.Add(time.Second)
		}
		step2JSON(w, http.StatusOK, p.wire(number))
	case r.Method == http.MethodGet && len(parts) == 3 && parts[2] == "reviews":
		step2JSON(w, http.StatusOK, p.reviews)
	case r.Method == http.MethodPut && len(parts) == 3 && parts[2] == "merge":
		g.merge(w, r, p)
	default:
		http.NotFound(w, r)
	}
}

func (g *fakeGitHubServer) listPulls(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	if state != "open" && state != "all" {
		http.Error(w, "expected state=open or state=all", http.StatusBadRequest)
		return
	}
	prs := []map[string]any{}
	for _, number := range slices.Sorted(maps.Keys(g.prs)) {
		p := g.prs[number]
		if (state == "open" && !p.merged) || (state == "all" && p.listAll) {
			prs = append(prs, p.wire(number))
		}
	}
	step2JSON(w, http.StatusOK, prs)
}

func (g *fakeGitHubServer) checks(w http.ResponseWriter, r *http.Request, parts []string) {
	if r.Method != http.MethodGet || len(parts) != 3 || parts[2] != "check-runs" {
		http.NotFound(w, r)
		return
	}
	for _, p := range g.prs {
		if p.sha == parts[1] && p.green {
			step2JSON(w, http.StatusOK, map[string]any{"check_runs": []map[string]any{{
				"id": 1, "name": "ci", "status": "completed", "conclusion": "success", "head_sha": p.sha,
			}}})
			return
		}
	}
	// No successful CI snapshot has been released for this ref yet.
	http.Error(w, "check runs not yet available", http.StatusServiceUnavailable)
}

func (*fakeGitHubServer) merge(w http.ResponseWriter, r *http.Request, p *step3PR) {
	var body step3Merge
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid merge body", http.StatusBadRequest)
		return
	}
	p.merges = append(p.merges, body)
	fault := p.fault
	p.fault = 0
	if fault == http.StatusConflict {
		// Simulate a push between the successful detail read and the atomic PUT.
		p.sha = "sha-v2"
		p.updatedAt = p.updatedAt.Add(time.Second)
		p.approve(step3Author)
	}
	if body.SHA != p.sha || fault == http.StatusConflict || p.merged {
		http.Error(w, "stale merge", http.StatusConflict)
		return
	}
	if body.Method != "squash" {
		http.Error(w, "expected squash", http.StatusBadRequest)
		return
	}
	// Deliberately do not enforce labels in the fake write endpoint. The
	// provider must block before PUT; a server-side rejection could mask it.
	p.merged = true
	p.updatedAt = p.updatedAt.Add(time.Second)
	if fault == http.StatusBadGateway {
		http.Error(w, "response lost after commit", http.StatusBadGateway)
		return
	}
	step2JSON(w, http.StatusOK, map[string]any{"merged": true, "sha": p.sha})
}

type fakeSofaServer struct {
	server         *httptest.Server
	mu             sync.Mutex
	runs           map[string]sofa.RunInfo
	CreateRunCalls int
	GetRunCalls    int
	abortCreates   int
	createAccepted chan struct{}
	createRelease  chan struct{}
}

func (s *fakeSofaServer) holdNextCreateAbort() (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	accepted := make(chan struct{})
	release := make(chan struct{})
	s.abortCreates++
	s.createAccepted = accepted
	s.createRelease = release
	var once sync.Once
	return accepted, func() { once.Do(func() { close(release) }) }
}

func (s *fakeSofaServer) getRunCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.GetRunCalls
}

func (s *fakeSofaServer) completeRun(t *testing.T) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.runs) != 1 {
		t.Fatalf("want one accepted run to complete, got %v", s.runs)
	}
	for id, run := range s.runs {
		run.Status, run.PRNumber, run.UpdatedAt = "SUCCEEDED", 42, step3Epoch.Add(time.Second)
		s.runs[id] = run
		return id
	}
	t.Fatal("no sofa run to complete")
	return ""
}

func (s *fakeSofaServer) snapshot() (int, map[string]sofa.RunInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.CreateRunCalls, maps.Clone(s.runs)
}

func (s *fakeSofaServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.Method == http.MethodPost && r.URL.Path == step3Runs {
		s.CreateRunCalls++
	}
	if !step2CheckAuth(w, r, step3SofaToken) {
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == step3Runs:
		s.create(w, r)
	case r.Method == http.MethodGet && r.URL.Path == step3Runs:
		runs := slices.Collect(maps.Values(s.runs))
		step2JSON(w, http.StatusOK, map[string]any{"runs": runs})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, step3Runs+"/"):
		s.GetRunCalls++
		id := strings.TrimPrefix(r.URL.Path, step3Runs+"/")
		run, ok := s.runs[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		step2JSON(w, http.StatusOK, run)
	default:
		http.NotFound(w, r)
	}
}

func (s *fakeSofaServer) create(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(4096); err != nil {
		http.Error(w, "expected multipart plan upload", http.StatusBadRequest)
		return
	}
	defer func() { _ = r.MultipartForm.RemoveAll() }()
	id := r.FormValue("run_id")
	var envs map[string]string
	if sofa.ValidateRunID(id) != nil || !strings.HasPrefix(id, "nerv-") ||
		json.Unmarshal([]byte(r.FormValue("envs")), &envs) != nil ||
		!maps.Equal(envs, map[string]string{"ISSUE_NUMBER": "1", "REPO": step3Repo}) {
		http.Error(w, "invalid idempotent run ID or environment", http.StatusBadRequest)
		return
	}
	plan, _, err := r.FormFile("plan")
	if err != nil {
		http.Error(w, "missing plan", http.StatusBadRequest)
		return
	}
	defer func() { _ = plan.Close() }()
	data, err := io.ReadAll(plan)
	if err != nil || string(data) != step3PlanBytes {
		http.Error(w, "incorrect plan bytes", http.StatusBadRequest)
		return
	}
	if _, exists := s.runs[id]; exists {
		http.Error(w, "run already exists", http.StatusConflict)
		return
	}
	run := sofa.RunInfo{RunID: id, Status: "RUNNING", UpdatedAt: step3Epoch}
	s.runs[id] = run
	if s.abortCreates > 0 {
		s.abortCreates--
		if s.createAccepted != nil {
			accepted, release := s.createAccepted, s.createRelease
			s.createAccepted, s.createRelease = nil, nil
			close(accepted)
			<-release
		}
		panic(http.ErrAbortHandler)
	}
	step2JSON(w, http.StatusCreated, run)
}
