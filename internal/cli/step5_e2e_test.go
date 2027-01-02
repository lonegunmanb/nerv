package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/shadow"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	githubprovider "github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
	"github.com/lonegunmanb/nerv/providers/typesafe"
	"github.com/zclconf/go-cty/cty"
)

// TestStep5CLI_Adversarial maps the Stage 7 Slice 052 probes:
// Probe 1: wild GitHub issue semantic triage (low-confidence safety brake vs high-confidence route).
// Probe 2: parallel multi-question Noul, VaultFence egress block, and credential redaction.
// Probe 3: shadow dual-run zero external side effects and permission-clipped shadow REST.
// Probe 4: cutover hot update, zero ghost timeout, cooldown preservation, SQLite cold restart.
// Probe 5: single-binary boundary and <2s graceful shutdown with zero duplicate external actions.
//
// The QC regression suite below locks in the Slice 052 review findings:
// QC-001 binding generation staging, QC-002 non-blocking shadow, QC-003 compiled
// shadow predicates, QC-004 queued egress reauthorization, QC-005 stale shadow
// fences, QC-006 synthetic judge trigger routing, QC-007 cache-hit pairing,
// QC-008 generation-scoped cache, QC-009 full wire-payload redaction, and the
// probe 1-4 oracle hardening from QC-010, QC-011, QC-012, and QC-014.
func TestStep5CLI_Adversarial(t *testing.T) {
	t.Parallel()
	step5RunScenario(t)
	step5AssertSingleBinary(t)
}

// TestStep5CLI_MilestoneE2E is the full Step 5 acceptance loop over one real
// SQLite-backed CLI daemon, fake GitHub, and fake typesafe HTTP judge.
func TestStep5CLI_MilestoneE2E(t *testing.T) {
	t.Parallel()
	step5RunScenario(t)
}

func step5RunScenario(t *testing.T) {
	t.Helper()
	outerT := t
	github := newStep5GitHub(t)
	typesafe := &step5Typesafe{idx: map[int64]int64{}}
	tsServer := httptest.NewServer(http.HandlerFunc(typesafe.serveHTTP))
	t.Cleanup(tsServer.Close)
	primaryTypesafe, primaryServer := step5StartTypesafe(outerT)
	primaryTypesafe.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
		return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
	})
	candidateTypesafe, candidateServer := step5StartTypesafe(outerT)
	candidateTypesafe.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
		return map[string]any{"distribution": map[string]float64{"bug_report": 0.05, "question": 0.95}}, 0, true
	})

	secrets, err := plugin.NewStaticSecretResolver(map[string]string{
		"gh":       "fixture-gh-token",
		"typesafe": "fixture-typesafe-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	transport := &step5LoopbackTransport{base: &http.Transport{Proxy: nil}}
	t.Cleanup(transport.CloseIdleConnections)
	opts := cli.Options{
		Providers: step5DefaultProviders(t, &step5GitHubProvider{Provider: githubprovider.NewProvider()}),
		Secrets:   secrets,
		HTTPClient: &http.Client{
			Transport:     transport,
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	state := t.TempDir()
	d := step5StartDaemon(t, opts, state)
	step5CreateDirs(t, d)
	t.Cleanup(func() {
		t.Logf("step5 diagnostics: github_gets=%d github_posts=%+v typesafe=%+v", github.gets.Load(), github.postsSnapshot(), typesafe.snapshot())
	})

	// Probe 1: newly opened GitHub issues with no comments, low-confidence label
	// safety brake vs high-confidence route, and a processing barrier for exact counts.
	t.Run("probe1_semantic_triage", func(t *testing.T) {
		step5AddUnit(t, opts, state, "triage-unit", "/ops/ci", step5TriageHCL(github.server.URL, tsServer.URL))
		step5WaitUnitLoaded(t, d, "triage-unit")
		github.seedIssue(1, "LOW confidence issue that needs a human")
		github.seedIssue(2, "HIGH confidence issue safe to auto-fix")
		step5Until(t, d.ctx, "low-confidence issue label safety brake", func() bool {
			return github.countLabelPosts(1, "needs-triage") == 1
		})
		step5Until(t, d.ctx, "high-confidence issue comment route", func() bool {
			return github.countPosts(2, "auto_fix") == 1
		})
		barrier := github.issueGets.Load()
		step5Until(t, d.ctx, "issue polling processing barrier", func() bool {
			return github.issueGets.Load() >= barrier+2
		})
		if got := github.countPosts(1, "auto_fix"); got != 0 {
			t.Fatalf("low-confidence issue invoked high-confidence route %d times, want 0", got)
		}
		if got := github.countLabelRequests(2); got != 0 {
			t.Fatalf("high-confidence issue wrote %d label requests, want 0", got)
		}
		if got := github.countLabelPosts(1, "needs-triage"); got != 1 {
			t.Fatalf("low-confidence issue label writes = %d, want 1", got)
		}
		if got := github.countLabelRequests(1); got != 1 {
			t.Fatalf("low-confidence issue label POST requests = %d, want exactly 1", got)
		}
		st := step5OpenStore(t, state)
		defer func() { _ = st.Close() }()
		step5WaitJudgeOutcome(t, d.ctx, st, "triage-unit", "judge.typesafe_choice.triage", "acme/nerv#1", protocol.JudgeOutcomeAnswered)
		step5WaitJudgeOutcome(t, d.ctx, st, "triage-unit", "judge.typesafe_choice.triage", "acme/nerv#2", protocol.JudgeOutcomeAnswered)
	})

	// Probe 2: parallel multi-question Noul, VaultFence egress block, and secret redaction.
	t.Run("probe2_noul_vault_redaction", func(t *testing.T) {
		step5AddUnit(t, opts, state, "noul-unit", "/ops/ci", step5NoulHCL(github.server.URL, tsServer.URL))
		step5AddUnit(t, opts, state, "vault-unit", "/personal/vault", step5VaultHCL(github.server.URL, tsServer.URL))
		step5AddUnit(t, opts, state, "fenced-public-unit", "/fenced-public", step5FencedPublicHCL(github.server.URL, tsServer.URL))
		step5AddUnit(t, opts, state, "redact-unit", "/ops/ci", step5RedactHCL(github.server.URL, tsServer.URL))
		step5WaitUnitLoaded(t, d, "noul-unit")
		step5WaitUnitLoaded(t, d, "vault-unit")
		step5WaitUnitLoaded(t, d, "fenced-public-unit")
		step5WaitUnitLoaded(t, d, "redact-unit")

		github.seed(3, "parallel multi question event")
		step5Until(t, d.ctx, "parallel Noul route", func() bool {
			return github.countPosts(3, "parallel-noul") == 1
		})
		var noulReq *step5TypeRequest
		step5Until(t, d.ctx, "Noul request with both questions", func() bool {
			for _, req := range typesafe.snapshot() {
				if req.Kind == spiKindNoul && req.Text == "parallel multi question event" {
					copied := req
					noulReq = &copied
					return true
				}
			}
			return false
		})
		if noulReq == nil || noulReq.Questions["intent_a"] == "" || noulReq.Questions["intent_b"] == "" {
			t.Fatalf("typesafe Noul request did not carry both independent questions: %+v", noulReq)
		}

		st := step5OpenStore(t, state)
		defer func() { _ = st.Close() }()

		// VaultFence: both a private+fenced directory and a public+fenced
		// directory must block external-cloud judges with the fence reason.
		github.seed(30, "VAULT private issue that must never leave the fence")
		step5WaitJudgeAbstain(t, d.ctx, st, "vault-unit", "judge.typesafe_choice.vault_triage", "acme/nerv#30", "vault_fence_blocks_external_egress")
		if got := github.countPosts(30, "vault-should-not-run"); got != 0 {
			t.Fatalf("VaultFence unit executed %d external reflexes, want 0", got)
		}

		github.seed(32, "FENCED public issue blocked only by VaultFence")
		step5WaitJudgeAbstain(t, d.ctx, st, "fenced-public-unit", "judge.typesafe_choice.fenced_triage", "acme/nerv#32", "vault_fence_blocks_external_egress")
		if got := github.countPosts(32, "fenced-public-ran"); got != 0 {
			t.Fatalf("fenced public unit executed %d external reflexes, want 0", got)
		}

		github.seed(31, "redact credential ghp_secret1234567890abcdef from public event")
		step5Until(t, d.ctx, "public event redacts credential", func() bool {
			for _, req := range typesafe.snapshot() {
				if strings.Contains(req.Text, "redact credential") {
					return strings.Contains(req.Text, "[REDACTED]") && !strings.Contains(req.Text, "ghp_secret1234567890abcdef")
				}
			}
			return false
		})

		// Removing the fence allows the control event through exactly once.
		status, body := d.request(t, http.MethodPatch, "/api/v1/directories/settings?path=%2Ffenced-public", map[string]any{
			"visibility":  "public",
			"vault_fence": false,
		}, false)
		if status != http.StatusOK {
			t.Fatalf("remove vault fence status=%d body=%s", status, body)
		}
		github.seed(33, "FENCED public control after fence removal")
		step5Until(t, d.ctx, "fenced public control delivered once", func() bool {
			return github.countPosts(33, "fenced-public-ran") == 1
		})
		controlHits := 0
		for _, req := range typesafe.snapshot() {
			if strings.Contains(req.Text, "FENCED public control after fence removal") {
				controlHits++
			}
		}
		if controlHits != 1 {
			t.Fatalf("control event reached typesafe %d times after fence removal, want 1", controlHits)
		}
		for _, req := range typesafe.snapshot() {
			if strings.Contains(req.Text, "VAULT private issue") || strings.Contains(req.Text, "FENCED public issue blocked") {
				t.Fatalf("VaultFence leaked event to external typesafe endpoint: %+v", req)
			}
		}
	})

	// Probe 3: shadow dual-run keeps external side effects strictly primary-only
	// and clips private shadow comparisons from agents.
	t.Run("probe3_shadow_dual_run", func(t *testing.T) {
		step5AddUnit(t, opts, state, "shadow-unit", "/ops/ci", step5ShadowUnitHCL(
			github.server.URL, primaryServer.URL, candidateServer.URL,
			"self.event.issue_number == 40", "", "", "", ""))
		step5AddUnit(t, opts, state, "private-shadow-unit", "/sec/private", step5PrivateShadowHCL(
			github.server.URL, primaryServer.URL, candidateServer.URL))
		step5WaitUnitLoaded(t, d, "shadow-unit")
		step5WaitUnitLoaded(t, d, "private-shadow-unit")

		github.seed(40, "HIGH shadow primary event")
		step5Until(t, d.ctx, "primary shadow action executes once", func() bool {
			return github.countPosts(40, "auto_fix") == 1
		})
		step5WaitShadowCompared(t, d, "shadow-unit", "judge.typesafe_choice.shadow_triage", 1)
		time.Sleep(100 * time.Millisecond)
		if got := github.countPosts(40, "auto_fix"); got != 1 {
			t.Fatalf("shadow dual-run executed primary action %d times, want 1 (shadow must be zero side effect)", got)
		}
		if got := github.countPosts(40, "brake"); got != 0 {
			t.Fatalf("shadow candidate drove the brake %d times, want 0", got)
		}
		summary, ok := step5ShadowDiffSummary(t, d, "shadow-unit", "judge.typesafe_choice.shadow_triage")
		if !ok || summary.TotalCompared < 1 || summary.DisagreedCount < 1 {
			t.Fatalf("shadow summary = %+v ok=%v, want TotalCompared>=1 DisagreedCount>=1", summary, ok)
		}
		diffs := step5ShadowDiffs(t, d, "shadow-unit")
		foundOpposing := false
		for _, diff := range diffs {
			if diff.ShadowJudge == "judge.typesafe_choice.shadow_triage" &&
				diff.PrimaryOutcome == protocol.JudgeOutcomeAnswered &&
				diff.ShadowOutcome == protocol.JudgeOutcomeAnswered &&
				strings.Contains(diff.PrimarySummary, "bug_report") &&
				strings.Contains(diff.ShadowSummary, "question") {
				foundOpposing = true
			}
		}
		if !foundOpposing {
			t.Fatalf("shadow diffs missing answered bug_report vs answered question pair: %+v", diffs)
		}
		if len(primaryTypesafe.snapshot()) != 1 || len(candidateTypesafe.snapshot()) != 1 {
			t.Fatalf("aliased judge calls primary=%d candidate=%d, want 1/1", len(primaryTypesafe.snapshot()), len(candidateTypesafe.snapshot()))
		}

		github.seed(41, "PRIVATE shadow comparison event")
		step5Until(t, d.ctx, "private shadow action executes once", func() bool {
			return github.countPosts(41, "auto_fix") == 1
		})
		step5WaitShadowCompared(t, d, "private-shadow-unit", "judge.typesafe_choice.shadow_triage", 1)

		ownerStatus, ownerSummaries, _ := step5ShadowSummary(t, d, "private-shadow-unit", false)
		if ownerStatus != http.StatusOK || len(ownerSummaries) == 0 || ownerSummaries[0].TotalCompared < 1 {
			t.Fatalf("owner private summary status=%d summaries=%+v", ownerStatus, ownerSummaries)
		}
		ownerDiffStatus, ownerDiffBody := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id=private-shadow-unit", nil, false)
		if ownerDiffStatus != http.StatusOK {
			t.Fatalf("owner private diffs status=%d body=%s", ownerDiffStatus, ownerDiffBody)
		}
		ownerDiffs, ok := step5DecodeOK[[]shadow.ShadowDiffRecord](ownerDiffBody)
		if !ok || len(ownerDiffs) == 0 {
			t.Fatalf("owner private diffs empty: %s", ownerDiffBody)
		}

		agentPublicStatus, agentPublicSummaries, _ := step5ShadowSummary(t, d, "shadow-unit", true)
		if agentPublicStatus != http.StatusOK || len(agentPublicSummaries) == 0 {
			t.Fatalf("agent public summary status=%d summaries=%+v", agentPublicStatus, agentPublicSummaries)
		}
		agentListStatus, agentListBody := d.request(t, http.MethodGet, "/api/v1/shadow/summary", nil, true)
		if agentListStatus != http.StatusOK {
			t.Fatalf("agent shadow summary list status=%d body=%s", agentListStatus, agentListBody)
		}
		agentList, ok := step5DecodeOK[[]shadow.ShadowSummary](agentListBody)
		if !ok {
			t.Fatalf("decode agent shadow list: %s", agentListBody)
		}
		sawPublic := false
		for _, item := range agentList {
			if item.UnitID == "private-shadow-unit" {
				t.Fatalf("agent summary list leaked private unit: %+v", item)
			}
			if item.UnitID == "shadow-unit" {
				sawPublic = true
			}
		}
		if !sawPublic {
			t.Fatalf("agent summary list missing public unit: %+v", agentList)
		}
		agentPublicDiffStatus, agentPublicDiffBody := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id=shadow-unit", nil, true)
		if agentPublicDiffStatus != http.StatusOK || !bytes.Contains(agentPublicDiffBody, []byte("shadow_triage")) {
			t.Fatalf("agent public diffs status=%d body=%s", agentPublicDiffStatus, agentPublicDiffBody)
		}

		privateSummaryStatus, _, privateSummaryBody := step5ShadowSummary(t, d, "private-shadow-unit", true)
		missingSummaryStatus, _, missingSummaryBody := step5ShadowSummary(t, d, "missing-unit", true)
		if privateSummaryStatus != http.StatusNotFound || missingSummaryStatus != http.StatusNotFound || !bytes.Equal(privateSummaryBody, missingSummaryBody) {
			t.Fatalf("agent summary 404 mismatch: private=%d/%q missing=%d/%q", privateSummaryStatus, privateSummaryBody, missingSummaryStatus, missingSummaryBody)
		}
		privateDiffStatus, privateDiffBody := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id=private-shadow-unit", nil, true)
		missingDiffStatus, missingDiffBody := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id=missing-unit", nil, true)
		if privateDiffStatus != http.StatusNotFound || missingDiffStatus != http.StatusNotFound || !bytes.Equal(privateDiffBody, missingDiffBody) {
			t.Fatalf("agent diffs 404 mismatch: private=%d/%q missing=%d/%q", privateDiffStatus, privateDiffBody, missingDiffStatus, missingDiffBody)
		}
	})

	// Probe 4: cutover hot update, ghost timeout absence, cooldown preservation, cold SQLite restart.
	var restarted *step5Daemon
	t.Run("probe4_cutover_and_cold_restart", func(t *testing.T) {
		step5AddUnit(t, opts, state, "cutover-unit", "/ops/ci", step5CutoverHCL(github.server.URL, false))
		step5WaitUnitLoaded(t, d, "cutover-unit")
		github.seed(70, "tick")
		step5Until(t, d.ctx, "v1 cutover action", func() bool {
			return github.countPosts(70, "cutover-action") == 1
		})
		st := step5OpenStore(t, state)
		defer func() { _ = st.Close() }()
		oldTimeoutActor := step5ActorIDWithInc("cutover-unit", "timeout.old_timeout", "issue-70", 0)
		var oldTimeout timeoutdomain.TimeoutState
		step5Until(t, d.ctx, "v1 timeout armed with future deadline", func() bool {
			timeoutState, ok := step5ReadTimeoutState(d.ctx, st, "cutover-unit", "timeout.old_timeout", "issue-70", 0)
			if !ok || timeoutState.Phase != timeoutdomain.PhaseArmed || timeoutState.NextFireAt == nil || !timeoutState.NextFireAt.After(time.Now()) {
				return false
			}
			oldTimeout = timeoutState
			return true
		})
		step5Until(t, d.ctx, "v1 timeout durable reminder", func() bool {
			reminders, err := step5RemindersFor(d.ctx, st, "timeout", oldTimeoutActor)
			return err == nil && len(reminders) > 0
		})
		oldDeadline := *oldTimeout.NextFireAt

		status, body := d.request(t, http.MethodPut, "/api/v1/units/cutover-unit/source", map[string]string{
			"confirm_unit_id": "cutover-unit",
			"reason":          "step5 cutover hot update",
			"source_hcl":      step5CutoverHCL(github.server.URL, true),
		}, false)
		if status != http.StatusOK {
			t.Fatalf("PUT cutover source status = %d body=%s", status, body)
		}
		step5Until(t, d.ctx, "v1 timeout reminder removed by cutover", func() bool {
			reminders, err := step5RemindersFor(d.ctx, st, "timeout", oldTimeoutActor)
			if err != nil || len(reminders) != 0 {
				return false
			}
			timeoutState, ok := step5ReadTimeoutState(d.ctx, st, "cutover-unit", "timeout.old_timeout", "issue-70", 0)
			return !ok || timeoutState.Phase != timeoutdomain.PhaseArmed
		})
		step5Until(t, d.ctx, "past old timeout deadline with zero ghost actions", func() bool {
			if got := github.countPosts(70, "ghost-timeout"); got != 0 {
				t.Fatalf("cutover left a ghost timeout that fired %d times", got)
			}
			return time.Now().After(oldDeadline.Add(250 * time.Millisecond))
		})
		if reminders, err := step5RemindersFor(d.ctx, st, "timeout", oldTimeoutActor); err != nil || len(reminders) != 0 {
			t.Fatalf("stale timeout reminder survived past old deadline: %+v err=%v", reminders, err)
		}

		// Send idle-2 alone and verify the renamed gate instance's slot is filled.
		github.seed(70, "idle-2")
		step5Until(t, d.ctx, "new gate filled with idle-2 for issue-70", func() bool {
			gateState, ok := step5ReadGateState(d.ctx, st, "cutover-unit", "gate.new_gate", "issue-70", 1)
			if !ok {
				return false
			}
			slot, found := gateState.Slots["body"]
			return found && strings.Contains(string(slot.ValueJSON), "idle-2")
		})

		github.seed(70, "tick")
		step5Until(t, d.ctx, "cutover cooldown suppresses repeated tick", func() bool {
			status, body := d.request(t, http.MethodGet, "/api/v1/actions?status=cooldown&unit_id=cutover-unit", nil, false)
			if status != http.StatusOK {
				return false
			}
			actions, ok := step5DecodeOK[[]engine.ActionSnapshot](body)
			if !ok {
				return false
			}
			for _, action := range actions {
				if action.UnitID == "cutover-unit" && int(action.SuppressedCooldownCount) >= 1 {
					return true
				}
			}
			return false
		})
		if got := github.countPosts(70, "cutover-action"); got != 1 {
			t.Fatalf("cooldown allowed duplicate external action after cutover: posts=%d", got)
		}

		status, body = d.request(t, http.MethodGet, "/api/v1/shadow/summary?unit_id=shadow-unit", nil, false)
		if status != http.StatusOK {
			t.Fatalf("pre-restart shadow summary status=%d body=%s", status, body)
		}
		preSummaries, ok := step5DecodeOK[[]shadow.ShadowSummary](body)
		if !ok || len(preSummaries) == 0 {
			t.Fatalf("pre-restart shadow summary absent: %s", body)
		}
		preCompared := preSummaries[0].TotalCompared
		prePosts := len(github.postsSnapshot())

		elapsed := d.stop(t)
		if elapsed >= 2*time.Second {
			t.Fatalf("graceful shutdown took %s, want < 2s", elapsed)
		}

		restarted = step5StartDaemon(outerT, opts, state)
		step5Until(t, restarted.ctx, "restarted shadow summary recovery", func() bool {
			status, body := restarted.request(t, http.MethodGet, "/api/v1/shadow/summary?unit_id=shadow-unit", nil, false)
			if status != http.StatusOK {
				return false
			}
			summaries, ok := step5DecodeOK[[]shadow.ShadowSummary](body)
			return ok && len(summaries) > 0 && summaries[0].TotalCompared == preCompared
		})
		step5Until(t, restarted.ctx, "restarted cooldown recovery", func() bool {
			status, body := restarted.request(t, http.MethodGet, "/api/v1/actions?status=cooldown&unit_id=cutover-unit", nil, false)
			if status != http.StatusOK {
				return false
			}
			actions, ok := step5DecodeOK[[]engine.ActionSnapshot](body)
			if !ok || len(actions) == 0 {
				return false
			}
			for _, action := range actions {
				if action.UnitID == "cutover-unit" && action.CooldownRemainingMS > 0 && int(action.SuppressedCooldownCount) >= 1 {
					return true
				}
			}
			return false
		})
		if reminders, err := step5RemindersFor(restarted.ctx, st, "timeout", oldTimeoutActor); err != nil || len(reminders) != 0 {
			t.Fatalf("stale timeout reminder restored after restart: %+v err=%v", reminders, err)
		}
		time.Sleep(200 * time.Millisecond)
		if got := len(github.postsSnapshot()); got != prePosts {
			t.Fatalf("cold restart replayed external actions: posts before=%d after=%d", prePosts, got)
		}

		github.seed(70, "idle-3")
		github.seed(70, "tick")
		step5Until(t, restarted.ctx, "post-restart cooldown suppression", func() bool {
			status, body := restarted.request(t, http.MethodGet, "/api/v1/actions?status=cooldown&unit_id=cutover-unit", nil, false)
			if status != http.StatusOK {
				return false
			}
			actions, ok := step5DecodeOK[[]engine.ActionSnapshot](body)
			if !ok {
				return false
			}
			for _, action := range actions {
				if action.UnitID == "cutover-unit" && int(action.SuppressedCooldownCount) >= 2 {
					return true
				}
			}
			return false
		})
		if got := len(github.postsSnapshot()); got != prePosts {
			t.Fatalf("post-restart suppressed tick still wrote externally: posts before=%d after=%d", prePosts, got)
		}
	})

	// Probe 5: registry wiring and graceful exit over the restarted daemon.
	t.Run("probe5_graceful_shutdown", func(t *testing.T) {
		if _, ok := cli.DefaultProviderRegistry().Get("typesafe"); !ok {
			t.Fatal("DefaultProviderRegistry is missing typesafe provider")
		}
		if restarted == nil {
			t.Fatal("probe 4 did not leave a restarted daemon")
		}
		elapsed := restarted.stop(t)
		if elapsed >= 2*time.Second {
			t.Fatalf("restarted daemon shutdown took %s, want < 2s", elapsed)
		}
	})
}

const (
	step5PrimaryModel = "gpt-4.1-2025-04-14"
	step5ShadowModel  = "gpt-4.1-mini-2025-04-14"
	spiKindNoul       = "noul"
)

func step5TypesafeProvider(baseURL, alias, trust, model string) string {
	aliasLine := ""
	if alias != "" {
		aliasLine = fmt.Sprintf("\n  alias = %q", alias)
	}
	return fmt.Sprintf(`
provider "typesafe" {%s
  base_url = %q
  token_ref = secret.typesafe.ref
  endpoint_trust = %q
  model = %q
}
`, aliasLine, baseURL, trust, model)
}

func step5GitHubSignal(baseURL string) string {
	return fmt.Sprintf(`
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = "20ms"
}
`, baseURL)
}

func step5GitHubIssueSignal(baseURL string, pollInterval string) string {
	if pollInterval == "" {
		pollInterval = "20ms"
	}
	return fmt.Sprintf(`
signal "github_issue_opened" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = %q
}
`, baseURL, pollInterval)
}

func step5GitHubLabelReflex(name, on, when, label, baseURL string) string {
	return fmt.Sprintf(`
reflex "github_label_issue" %q {
  on = %s
  when = %s
  issue_number = self.event.issue_number
  label = %q
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, name, on, when, label, baseURL)
}

func step5GitHubReflex(name, on, when, body, baseURL string) string {
	return fmt.Sprintf(`
reflex "github_comment_issue" %q {
  on = %s
  when = %s
  issue_number = self.event.issue_number
  body = %q
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, name, on, when, body, baseURL)
}

func step5TriageHCL(githubURL, typesafeURL string) string {
	route := `match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug_report = "auto_fix", uncertain = "needs_human" })`
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubIssueSignal(githubURL, "20ms") + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_opened.incoming
  when = self.event.issue_number == 1 || self.event.issue_number == 2
  text = self.event.body
  criteria = "triage issue"
  options = ["bug_report", "question", "other"]
  model = %q
}
`, step5PrimaryModel) +
		step5GitHubReflex("auto_fix", "judge.typesafe_choice.triage.completed", route+` == "auto_fix"`, "auto_fix", githubURL) +
		step5GitHubLabelReflex("safety_brake", "judge.typesafe_choice.triage.completed", route+` == "needs_human"`, "needs-triage", githubURL)
}

func step5NoulHCL(githubURL, typesafeURL string) string {
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_noul" "intent" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 3
  text = self.event.body
  criteria = "multi hypothesis intent"
  questions = { intent_a = "Is A?", intent_b = "Is B?" }
  model = %q
}
`, step5PrimaryModel) +
		step5GitHubReflex("noul_route", "judge.typesafe_noul.intent.completed",
			`prob_above(judge.typesafe_noul.intent.intent_a, 0.8) && prob_above(judge.typesafe_noul.intent.intent_b, 0.8) == false`,
			"parallel-noul", githubURL)
}

func step5VaultHCL(githubURL, typesafeURL string) string {
	route := `match_answer(judge.typesafe_choice.vault_triage.answer, { min_prob = 0.70 }, { bug_report = "auto_fix", uncertain = "needs_human" })`
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "vault_triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 30
  text = self.event.body
  criteria = "vault triage"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel) +
		step5GitHubReflex("vault_action", "judge.typesafe_choice.vault_triage.completed", route+` == "auto_fix"`, "vault-should-not-run", githubURL)
}

func step5RedactHCL(githubURL, typesafeURL string) string {
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "token_probe" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 31
  text = self.event.body
  criteria = "inspect public event"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel)
}

func step5CutoverHCL(githubURL string, v2 bool) string {
	if !v2 {
		return step5GitHubSignal(githubURL) + fmt.Sprintf(`
gate "old_gate" {
  key_by = string
  on "comment" {
    from = signal.github_issue_comment.incoming
    when = self.event.issue_number == 70
    key = "issue-70"
  }
  merge {
    body = latest_by_revision(on.comment.comment_id, on.comment.body)
  }
  derived {
    ready = body == "tick"
    active = body != null
  }
}

timeout "old_timeout" {
  while = gate.old_gate.active
  after = "1500ms"
}

reflex "github_comment_issue" "cutover_action" {
  on = rising(gate.old_gate.ready)
  cooldown = "5m"
  require {
    condition = gate.old_gate.ready
    unchanged = [gate.old_gate.body]
  }
  issue_number = 70
  body = "cutover-action"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}

reflex "github_comment_issue" "ghost_timeout" {
  on = timeout.old_timeout.expired
  issue_number = 70
  body = "ghost-timeout"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, githubURL, githubURL)
	}
	return step5GitHubSignal(githubURL) + fmt.Sprintf(`
gate "new_gate" {
  key_by = string
  on "comment" {
    from = signal.github_issue_comment.incoming
    when = self.event.issue_number == 70
    key = "issue-70"
  }
  merge {
    body = latest_by_revision(on.comment.comment_id, on.comment.body)
  }
  derived {
    ready = body == "tick"
    active = body != null
  }
}

reflex "github_comment_issue" "cutover_action" {
  on = rising(gate.new_gate.ready)
  cooldown = "5m"
  require {
    condition = gate.new_gate.ready
    unchanged = [gate.new_gate.body]
  }
  issue_number = 70
  body = "cutover-action"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, githubURL)
}

func step5AssertSingleBinary(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join("..", "..", "cmd"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "nerv" || !entries[0].IsDir() {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("cmd/ must contain only cmd/nerv, got %v", names)
	}
}

func step5CreateDirs(t *testing.T, d *step5Daemon) {
	t.Helper()
	status, body := d.request(t, http.MethodPatch, "/api/v1/directories/settings?path=%2F", map[string]any{"visibility": "public"}, false)
	if status != http.StatusOK {
		t.Fatalf("root visibility status = %d body=%s", status, body)
	}
	for _, dir := range []struct {
		path   string
		vis    string
		fenced bool
	}{
		{"/ops", "public", false},
		{"/ops/ci", "public", false},
		{"/sec", "internal", false},
		{"/sec/private", "private", false},
		{"/fenced-public", "public", true},
		{"/personal", "private", false},
		{"/personal/vault", "private", true},
	} {
		status, body := d.request(t, http.MethodPost, "/api/v1/directories", map[string]any{
			"path":        dir.path,
			"visibility":  dir.vis,
			"vault_fence": dir.fenced,
		}, false)
		if status != http.StatusCreated {
			t.Fatalf("create dir %s status = %d body=%s", dir.path, status, body)
		}
	}
}

func step5AddUnit(t *testing.T, opts cli.Options, state, id, dir, source string) {
	t.Helper()
	path := filepath.Join(configDir(t, source), "unit.nerv.hcl")
	res := runCLI(t.Context(), opts,
		"watch", "add", path,
		"--id="+id,
		"--dir="+dir,
		"--state-dir="+state,
		"--json",
	)
	res.requireCode(t, cli.ExitOK)
}

func step5WaitUnitLoaded(t *testing.T, d *step5Daemon, unitID string) {
	t.Helper()
	step5Until(t, d.ctx, "unit "+unitID+" loaded", func() bool {
		status, body := d.request(t, http.MethodGet, "/api/v1/units/"+url.PathEscape(unitID)+"/topology", nil, false)
		return status == http.StatusOK && bytes.Contains(body, []byte(`"mode":"aggregated"`))
	})
}

func step5Until(t *testing.T, ctx context.Context, name string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	for !ready() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", name)
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", name, ctx.Err())
		}
	}
}

func step5DecodeOK[T any](body []byte) (T, bool) {
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		var zero T
		return zero, false
	}
	return out, true
}

type step5Exit struct {
	code   int
	stderr string
}

type step5Daemon struct {
	ctx     context.Context
	cancel  context.CancelFunc
	base    string
	state   string
	client  *http.Client
	exit    chan step5Exit
	stopped atomic.Bool
}

type step5LoopbackTransport struct {
	base *http.Transport
}

func (t *step5LoopbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("step5: request URL is nil")
	}
	host := req.URL.Hostname()
	if host != "localhost" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("step5: refusing non-loopback test request to %q", host)
		}
	}
	return t.base.RoundTrip(req)
}

func (t *step5LoopbackTransport) CloseIdleConnections() {
	if t != nil && t.base != nil {
		t.base.CloseIdleConnections()
	}
}

func step5StartDaemon(t *testing.T, opts cli.Options, state string) *step5Daemon {
	t.Helper()
	return step5StartDaemonWithArgs(t, opts, state)
}

func step5StartDaemonWithArgs(t *testing.T, opts cli.Options, state string, extraArgs ...string) *step5Daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	transport := &step5LoopbackTransport{base: &http.Transport{Proxy: nil}}
	t.Cleanup(transport.CloseIdleConnections)
	d := &step5Daemon{
		ctx:    ctx,
		cancel: cancel,
		state:  state,
		client: &http.Client{
			Transport:     transport,
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		exit: make(chan step5Exit, 1),
	}
	t.Cleanup(func() {
		if d.stopped.Swap(true) {
			return
		}
		d.cancel()
		select {
		case <-d.exit:
		case <-time.After(3 * time.Second):
		}
	})
	out := make(listenOutput, 2)
	args := []string{
		"server", "--dev", "--listen", "127.0.0.1:0",
		"--state-dir=" + state,
		"--watch-sync-interval=20ms",
		"--reminder-interval=20ms",
	}
	driverOverride := false
	for _, arg := range extraArgs {
		if strings.HasPrefix(arg, "--db-driver=") {
			driverOverride = true
			break
		}
	}
	if !driverOverride {
		args = append(args, "--db-driver=sqlite")
	}
	args = append(args, extraArgs...)
	go func() {
		var stderr bytes.Buffer
		code := cli.Execute(ctx, args, out, &stderr, opts)
		d.exit <- step5Exit{code: code, stderr: stderr.String()}
	}()
	select {
	case line := <-out:
		base := strings.TrimSpace(strings.TrimPrefix(line, "listening on "))
		if !strings.HasPrefix(base, "http://127.0.0.1:") {
			t.Fatalf("invalid readiness line %q", line)
		}
		d.base = base
	case res := <-d.exit:
		t.Fatalf("server exited before readiness: code=%d stderr=%s", res.code, res.stderr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server readiness")
	}
	return d
}

func (d *step5Daemon) stop(t *testing.T) time.Duration {
	t.Helper()
	if d.stopped.Swap(true) {
		t.Fatal("daemon already stopped")
	}
	start := time.Now()
	d.cancel()
	select {
	case res := <-d.exit:
		elapsed := time.Since(start)
		if res.code != cli.ExitOK {
			t.Fatalf("daemon exited with code %d stderr=%s", res.code, res.stderr)
		}
		return elapsed
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not shut down within 5s")
		return 0
	}
}

func (d *step5Daemon) request(t *testing.T, method, path string, body any, asAgent bool) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(d.ctx, method, d.base+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if asAgent {
		req.Header.Set("X-Nerv-Act-As-Type", "agent")
		req.Header.Set("X-Nerv-Act-As-ID", "step5-agent")
	}
	resp, err := d.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp.StatusCode, data
}

type step5Comment struct {
	ID                int64            `json:"id"`
	IssueURL          string           `json:"issue_url"`
	Body              string           `json:"body"`
	HTMLURL           string           `json:"html_url"`
	CreatedAt         string           `json:"created_at"`
	UpdatedAt         string           `json:"updated_at"`
	User              step5CommentUser `json:"user"`
	AuthorAssociation string           `json:"author_association"`
}

type step5CommentUser struct {
	Login string `json:"login"`
	ID    int64  `json:"id"`
}

type step5Post struct {
	Issue int64
	Body  string
}

type step5LabelPost struct {
	Issue  int64
	Labels []string
}

type step5Issue struct {
	Number            int64            `json:"number"`
	RequireGeneration string           `json:"-"`
	Title             string           `json:"title"`
	Body              string           `json:"body"`
	State             string           `json:"state"`
	User              step5CommentUser `json:"user"`
	AuthorAssociation string           `json:"author_association"`
	Labels            []string         `json:"labels"`
	CreatedAt         string           `json:"created_at"`
	UpdatedAt         string           `json:"updated_at"`
}

type step5GitHub struct {
	server     *httptest.Server
	gets       atomic.Int64
	issueGets  atomic.Int64
	mu         sync.Mutex
	base       time.Time
	seq        int64
	items      []step5Comment
	posts      []step5Post
	issues     []step5Issue
	labelPosts []step5LabelPost
}

func newStep5GitHub(t *testing.T) *step5GitHub {
	t.Helper()
	g := &step5GitHub{base: time.Now().UTC().Add(time.Hour)}
	g.server = httptest.NewServer(http.HandlerFunc(g.serveHTTP))
	t.Cleanup(g.server.Close)
	return g
}

func (g *step5GitHub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/nerv/issues":
		g.issueGets.Add(1)
		generation := strings.TrimSpace(r.Header.Get("X-Step5-Generation"))
		g.mu.Lock()
		issues := make([]step5Issue, 0, len(g.issues))
		for _, issue := range g.issues {
			if issue.RequireGeneration == "" || issue.RequireGeneration == generation {
				issues = append(issues, issue)
			}
		}
		g.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(issues)
	case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/nerv/issues/comments":
		g.gets.Add(1)
		g.mu.Lock()
		items := append([]step5Comment(nil), g.items...)
		g.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(items)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/repos/acme/nerv/issues/") && strings.HasSuffix(r.URL.Path, "/comments"):
		g.postComment(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/repos/acme/nerv/issues/") && strings.HasSuffix(r.URL.Path, "/labels"):
		g.postLabels(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (g *step5GitHub) postComment(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/repos/acme/nerv/issues/")
	trimmed = strings.TrimSuffix(trimmed, "/comments")
	issueNumber, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		http.Error(w, "bad issue", http.StatusBadRequest)
		return
	}
	var payload struct {
		Body string `json:"body"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	g.mu.Lock()
	g.seq++
	id := 100000 + g.seq
	ts := g.base.Add(time.Duration(g.seq) * time.Second).Format(time.RFC3339Nano)
	g.posts = append(g.posts, step5Post{Issue: issueNumber, Body: payload.Body})
	g.mu.Unlock()
	comment := step5Comment{
		ID:                id,
		IssueURL:          fmt.Sprintf("https://api.github.com/repos/acme/nerv/issues/%d", issueNumber),
		Body:              payload.Body,
		HTMLURL:           fmt.Sprintf("https://example.invalid/comments/%d", id),
		CreatedAt:         ts,
		UpdatedAt:         ts,
		User:              step5CommentUser{Login: "nerv-bot", ID: 99},
		AuthorAssociation: "BOT",
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(comment)
}

func (g *step5GitHub) postLabels(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/repos/acme/nerv/issues/")
	trimmed = strings.TrimSuffix(trimmed, "/labels")
	issueNumber, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		http.Error(w, "bad issue", http.StatusBadRequest)
		return
	}
	var payload struct {
		Labels []string `json:"labels"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "bad labels", http.StatusBadRequest)
		return
	}
	g.mu.Lock()
	g.labelPosts = append(g.labelPosts, step5LabelPost{Issue: issueNumber, Labels: append([]string(nil), payload.Labels...)})
	g.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode([]map[string]string{{"name": strings.Join(payload.Labels, ",")}})
}

func (g *step5GitHub) seed(issue int64, body string) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq++
	ts := g.base.Add(time.Duration(g.seq) * time.Second).Format(time.RFC3339Nano)
	id := g.seq
	g.items = append(g.items, step5Comment{
		ID:                id,
		IssueURL:          fmt.Sprintf("https://api.github.com/repos/acme/nerv/issues/%d", issue),
		Body:              body,
		HTMLURL:           fmt.Sprintf("https://example.invalid/comments/%d", id),
		CreatedAt:         ts,
		UpdatedAt:         ts,
		User:              step5CommentUser{Login: "reporter", ID: 7},
		AuthorAssociation: "MEMBER",
	})
	return id
}

func (g *step5GitHub) seedIssue(number int64, body string) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq++
	ts := g.base.Add(time.Duration(g.seq) * time.Second).Format(time.RFC3339Nano)
	for i := range g.issues {
		if g.issues[i].Number == number {
			g.issues[i].Body = body
			g.issues[i].UpdatedAt = ts
			return number
		}
	}
	g.issues = append(g.issues, step5Issue{
		Number:            number,
		Title:             fmt.Sprintf("Issue %d", number),
		Body:              body,
		State:             "open",
		User:              step5CommentUser{Login: "reporter", ID: 7},
		AuthorAssociation: "MEMBER",
		Labels:            []string{},
		CreatedAt:         ts,
		UpdatedAt:         ts,
	})
	return number
}

func (g *step5GitHub) seedIssueGen(number int64, body, generation string) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq++
	ts := g.base.Add(time.Duration(g.seq) * time.Second).Format(time.RFC3339Nano)
	for i := range g.issues {
		if g.issues[i].Number == number {
			g.issues[i].Body = body
			g.issues[i].UpdatedAt = ts
			g.issues[i].RequireGeneration = generation
			return number
		}
	}
	g.issues = append(g.issues, step5Issue{
		Number:            number,
		RequireGeneration: generation,
		Title:             fmt.Sprintf("Issue %d", number),
		Body:              body,
		State:             "open",
		User:              step5CommentUser{Login: "reporter", ID: 7},
		AuthorAssociation: "MEMBER",
		Labels:            []string{},
		CreatedAt:         ts,
		UpdatedAt:         ts,
	})
	return number
}

func (g *step5GitHub) countPosts(issue int64, contains string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	count := 0
	for _, post := range g.posts {
		if post.Issue == issue && strings.Contains(post.Body, contains) {
			count++
		}
	}
	return count
}

func (g *step5GitHub) countLabelPosts(issue int64, label string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	count := 0
	for _, post := range g.labelPosts {
		if post.Issue != issue {
			continue
		}
		for _, got := range post.Labels {
			if got == label {
				count++
			}
		}
	}
	return count
}

func (g *step5GitHub) countLabelRequests(issue int64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	count := 0
	for _, post := range g.labelPosts {
		if post.Issue == issue {
			count++
		}
	}
	return count
}

func (g *step5GitHub) postsSnapshot() []step5Post {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]step5Post(nil), g.posts...)
}

type step5TypeRequest struct {
	OperationID string            `json:"operation_id"`
	Model       string            `json:"model"`
	Kind        string            `json:"kind"`
	Text        string            `json:"text"`
	Criteria    string            `json:"criteria"`
	Options     []string          `json:"options"`
	Questions   map[string]string `json:"questions"`
}

type step5Typesafe struct {
	mu            sync.Mutex
	requests      []step5TypeRequest
	rawBodies     []string
	idx           map[int64]int64
	override      func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool)
	defaultChoice func(req step5TypeRequest) map[string]float64
}

func (s *step5Typesafe) snapshot() []step5TypeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]step5TypeRequest(nil), s.requests...)
}

func (s *step5Typesafe) rawSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.rawBodies...)
}

func (s *step5Typesafe) setOverride(fn func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool)) {
	s.mu.Lock()
	s.override = fn
	s.mu.Unlock()
}

func (s *step5Typesafe) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/judge" {
		http.NotFound(w, r)
		return
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	var req step5TypeRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.requests = append(s.requests, req)
	s.rawBodies = append(s.rawBodies, string(raw))
	override := s.override
	defaultChoice := s.defaultChoice
	s.mu.Unlock()

	if override != nil {
		if payload, status, handled := override(r.Context(), req); handled {
			if status != 0 {
				w.WriteHeader(status)
				return
			}
			if payload != nil {
				writeStep5JSON(w, payload)
			}
			return
		}
	}

	var payload map[string]any
	switch req.Kind {
	case "choice":
		switch {
		case defaultChoice != nil:
			payload = map[string]any{"distribution": defaultChoice(req)}
		case strings.Contains(strings.ToLower(req.Model), "mini"):
			payload = map[string]any{"distribution": map[string]float64{"bug_report": 0.05, "question": 0.95}}
		case strings.Contains(req.Text, "LOW"):
			if step5Contains(req.Options, "other") {
				payload = map[string]any{"distribution": map[string]float64{"bug_report": 0.48, "question": 0.30, "other": 0.22}}
			} else {
				payload = map[string]any{"distribution": map[string]float64{"bug_report": 0.48, "question": 0.52}}
			}
		default:
			if step5Contains(req.Options, "other") {
				payload = map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.06, "other": 0.03}}
			} else {
				payload = map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}
			}
		}
	case "noul":
		if len(req.Questions) > 0 {
			probs := make(map[string]float64, len(req.Questions))
			for key := range req.Questions {
				if strings.HasSuffix(key, "_a") {
					probs[key] = 0.91
				} else {
					probs[key] = 0.12
				}
			}
			payload = map[string]any{"probs": probs}
		} else {
			payload = map[string]any{"prob": 0.88}
		}
	case "score":
		payload = map[string]any{"score_kind": "scalar", "value": 42.0, "confidence": 0.9}
	default:
		http.Error(w, "unsupported kind", http.StatusBadRequest)
		return
	}
	payload["usage"] = map[string]any{"prompt_tokens": 32, "completion_tokens": 8, "cost_usd": 0.0004}
	writeStep5JSON(w, payload)
}

func writeStep5JSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func step5Contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func step5DefaultProviders(t *testing.T, gh plugin.Provider) *plugin.Registry {
	t.Helper()
	reg := plugin.NewRegistry()
	for _, provider := range []plugin.Provider{gh, sofa.NewProvider(), typesafe.NewProvider()} {
		if err := reg.Register(provider); err != nil {
			t.Fatal(err)
		}
	}
	return reg
}

type step5GitHubProvider struct {
	*githubprovider.Provider
}

func (p *step5GitHubProvider) Schemas() []plugin.BlockSchema {
	base := p.Provider.Schemas()
	return append(base, step5IssueOpenedSignalSchema(), step5LabelIssueActionSchema())
}

func (p *step5GitHubProvider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if spec.SignalType == "github_issue_opened" {
		return step5NewIssueOpenedPoller(spec, deps)
	}
	return p.Provider.NewPoller(spec, deps)
}

func (p *step5GitHubProvider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType == "github_label_issue" {
		return step5NewLabelIssueHandler(cfgJSON, deps)
	}
	return p.Provider.NewActionHandler(actionType, cfgJSON, deps)
}

func step5IssueOpenedSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  "github",
		TypeName:  "github_issue_opened",
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"repo":       {Name: "repo", Type: cty.String, Required: true},
			"token_ref":  {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
			"base_url":   {Name: "base_url", Type: cty.String, Required: false},
			"generation": {Name: "generation", Type: cty.String, Required: false},
		},
		Outputs: map[string]cty.Type{
			"issue_number":       cty.Number,
			"title":              cty.String,
			"body":               cty.String,
			"author":             cty.String,
			"author_association": cty.String,
			"labels":             cty.List(cty.String),
		},
	}
}

func step5LabelIssueActionSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    "github",
		TypeName:    "github_label_issue",
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes: map[string]plugin.AttrSchema{
			"issue_number": {Name: "issue_number", Type: cty.Number, Required: true},
			"label":        {Name: "label", Type: cty.String, Required: true},
			"repo":         {Name: "repo", Type: cty.String, Required: false},
			"base_url":     {Name: "base_url", Type: cty.String, Required: false},
			"token_ref":    {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
		},
	}
}

type step5GitHubActionConfig struct {
	Repo       string `json:"repo"`
	TokenRef   string `json:"token_ref"`
	BaseURL    string `json:"base_url"`
	Generation string `json:"generation,omitempty"`
}

type step5IssueCursor struct {
	LastNumber int64 `json:"last_number"`
}

type step5IssueOpenedPoller struct {
	cfg     step5GitHubActionConfig
	client  *http.Client
	secrets plugin.SecretResolver
	now     func() time.Time
	signal  string
}

func step5NewIssueOpenedPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	var cfg step5GitHubActionConfig
	if err := json.Unmarshal(spec.ConfigJSON, &cfg); err != nil {
		return nil, fmt.Errorf("step5: decode issue poller config: %w", err)
	}
	if strings.TrimSpace(cfg.Repo) == "" || strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("step5: issue poller requires repo and base_url")
	}
	client := deps.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	signal := spec.ID
	if strings.TrimSpace(signal) == "" {
		signal = "github_issue_opened"
	}
	p := &step5IssueOpenedPoller{
		cfg:     cfg,
		client:  client,
		secrets: deps.Secrets,
		now:     now,
		signal:  signal,
	}
	return p.poll, nil
}

func (p *step5IssueOpenedPoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	var cur step5IssueCursor
	if rawCursor != "" {
		if err := json.Unmarshal([]byte(rawCursor), &cur); err != nil {
			return plugin.PollResult{}, fmt.Errorf("step5: decode issue cursor: %w", err)
		}
	}
	endpoint := strings.TrimRight(p.cfg.BaseURL, "/") + "/repos/" + p.cfg.Repo + "/issues?state=open&per_page=100"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return plugin.PollResult{}, err
	}
	if p.cfg.TokenRef != "" && p.secrets != nil {
		secret, resolveErr := p.secrets.Resolve(ctx, p.cfg.TokenRef)
		if resolveErr != nil {
			return plugin.PollResult{}, resolveErr
		}
		req.Header.Set("Authorization", "Bearer "+secret.Value())
	}
	if strings.TrimSpace(p.cfg.Generation) != "" {
		req.Header.Set("X-Step5-Generation", p.cfg.Generation)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return plugin.PollResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return plugin.PollResult{}, fmt.Errorf("step5: issue list status %d", resp.StatusCode)
	}
	var issues []step5Issue
	if err := json.NewDecoder(resp.Body).Decode(&issues); err != nil {
		return plugin.PollResult{}, fmt.Errorf("step5: decode issues: %w", err)
	}
	sort.Slice(issues, func(i, j int) bool { return issues[i].Number < issues[j].Number })
	events := make([]plugin.EventEnvelope, 0, len(issues))
	next := cur.LastNumber
	observed := p.now().UTC()
	for _, issue := range issues {
		if issue.Number <= cur.LastNumber {
			continue
		}
		if issue.Number > next {
			next = issue.Number
		}
		payload, marshalErr := json.Marshal(map[string]any{
			"issue_number":       issue.Number,
			"title":              issue.Title,
			"body":               issue.Body,
			"author":             issue.User.Login,
			"author_association": issue.AuthorAssociation,
			"labels":             issue.Labels,
		})
		if marshalErr != nil {
			return plugin.PollResult{}, marshalErr
		}
		eventID := fmt.Sprintf("github_issue_opened:%s#%d:%s", p.cfg.Repo, issue.Number, issue.UpdatedAt)
		occurred := observed
		if parsed, parseErr := time.Parse(time.RFC3339Nano, issue.UpdatedAt); parseErr == nil {
			occurred = parsed.UTC()
		}
		events = append(events, plugin.EventEnvelope{
			EventID:      eventID,
			RootEventIDs: []string{eventID},
			OccurredAt:   &occurred,
			ObservedAt:   observed,
			SignalType:   "github_issue_opened",
			SignalName:   p.signal,
			ResourceKey:  fmt.Sprintf("%s#%d", p.cfg.Repo, issue.Number),
			Payload:      payload,
		})
	}
	nextCursor, err := json.Marshal(step5IssueCursor{LastNumber: next})
	if err != nil {
		return plugin.PollResult{}, err
	}
	return plugin.PollResult{Events: events, NextCursor: string(nextCursor)}, nil
}

type step5LabelIssueHandler struct {
	cfg     step5GitHubActionConfig
	client  *http.Client
	secrets plugin.SecretResolver
	now     func() time.Time
}

func step5NewLabelIssueHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	var cfg step5GitHubActionConfig
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, fmt.Errorf("step5: decode label action config: %w", err)
	}
	if strings.TrimSpace(cfg.Repo) == "" || strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("step5: label action requires repo and base_url")
	}
	client := deps.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &step5LabelIssueHandler{cfg: cfg, client: client, secrets: deps.Secrets, now: now}, nil
}

func (h *step5LabelIssueHandler) receipt(operationID string, status plugin.ActionStatus) plugin.ActionReceipt {
	return plugin.ActionReceipt{OperationID: operationID, Status: status, ObservedAt: h.now().UTC()}
}

func (h *step5LabelIssueHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	var payload struct {
		IssueNumber int64  `json:"issue_number"`
		Label       string `json:"label"`
	}
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusFailed), err
	}
	if payload.IssueNumber <= 0 || strings.TrimSpace(payload.Label) == "" {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusFailed), fmt.Errorf("step5: invalid label action payload")
	}
	raw, err := json.Marshal(map[string][]string{"labels": {payload.Label}})
	if err != nil {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusFailed), err
	}
	endpoint := fmt.Sprintf("%s/repos/%s/issues/%d/labels", strings.TrimRight(h.cfg.BaseURL, "/"), h.cfg.Repo, payload.IssueNumber)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusFailed), err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if h.cfg.TokenRef != "" && h.secrets != nil {
		secret, resolveErr := h.secrets.Resolve(ctx, h.cfg.TokenRef)
		if resolveErr != nil {
			return h.receipt(req.Causal.OperationID, plugin.ActionStatusUnknown), resolveErr
		}
		httpReq.Header.Set("Authorization", "Bearer "+secret.Value())
	}
	resp, err := h.client.Do(httpReq)
	if err != nil {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusUnknown), err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= http.StatusBadRequest {
		return h.receipt(req.Causal.OperationID, plugin.ActionStatusFailed), nil
	}
	return h.receipt(req.Causal.OperationID, plugin.ActionStatusSucceeded), nil
}

func (h *step5LabelIssueHandler) Reconcile(_ context.Context, operationID, _ string) (plugin.ActionReceipt, error) {
	return h.receipt(operationID, plugin.ActionStatusUnknown), nil
}

func step5OpenStore(t *testing.T, state string) store.Store {
	t.Helper()
	st, err := cli.DefaultStoreRegistry().Open(t.Context(), "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func step5SeedDirs(t *testing.T, state string) {
	t.Helper()
	st := step5OpenStore(t, state)
	defer func() { _ = st.Close() }()
	now := time.Now().UTC()
	for _, dir := range []struct {
		path   string
		vis    store.Visibility
		fenced bool
	}{
		{"/", store.VisibilityPublic, false},
		{"/ops", store.VisibilityPublic, false},
		{"/ops/ci", store.VisibilityPublic, false},
		{"/sec", store.VisibilityInternal, false},
		{"/sec/private", store.VisibilityPrivate, false},
		{"/fenced-public", store.VisibilityPublic, true},
		{"/personal", store.VisibilityPrivate, false},
		{"/personal/vault", store.VisibilityPrivate, true},
	} {
		if err := st.UpsertDirectory(t.Context(), store.DirectoryRecord{
			Path: dir.path, Visibility: dir.vis, VaultFence: dir.fenced, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("seed directory %s: %v", dir.path, err)
		}
	}
}

func step5ActorID(unitID, addr, key string) string {
	return fmt.Sprintf("%d:%s|%d:%s|%s", len(unitID), unitID, len(addr), addr, key)
}

func step5ActorIDWithInc(unitID, addr, key string, incarnation uint64) string {
	base := step5ActorID(unitID, addr, key)
	if incarnation == 0 {
		return base
	}
	sep := strings.IndexByte(base, '|')
	if sep < 0 {
		return base
	}
	return base[:sep+1] + fmt.Sprintf("v%d|", incarnation) + base[sep+1:]
}

func step5ReadJudgeRecord(ctx context.Context, st store.Store, unitID, judgeAddr, resourceKey string) (engine.JudgeTelemetryRecord, bool) {
	sm, err := st.StateManager("judge_result", step5ActorID(unitID, judgeAddr, resourceKey))
	if err != nil {
		return engine.JudgeTelemetryRecord{}, false
	}
	var rec engine.JudgeTelemetryRecord
	if err := sm.Get(ctx, engine.KeyJudgeResult, &rec); err != nil {
		return engine.JudgeTelemetryRecord{}, false
	}
	return rec, true
}

func step5ReadJudgeAudit(ctx context.Context, st store.Store, unitID, judgeAddr, resourceKey, operationID string) (engine.JudgeTelemetryRecord, bool) {
	sm, err := st.StateManager("judge_result", step5ActorID(unitID, judgeAddr, resourceKey))
	if err != nil {
		return engine.JudgeTelemetryRecord{}, false
	}
	var rec engine.JudgeTelemetryRecord
	if err := sm.Get(ctx, engine.JudgeAuditStateKey(operationID), &rec); err != nil {
		return engine.JudgeTelemetryRecord{}, false
	}
	return rec, true
}

func step5WaitJudgeOutcome(t *testing.T, ctx context.Context, st store.Store, unitID, judgeAddr, resourceKey string, outcome protocol.JudgeOutcome) engine.JudgeTelemetryRecord {
	t.Helper()
	var got engine.JudgeTelemetryRecord
	step5Until(t, ctx, fmt.Sprintf("judge outcome %s for %s", outcome, resourceKey), func() bool {
		rec, ok := step5ReadJudgeRecord(ctx, st, unitID, judgeAddr, resourceKey)
		if ok && rec.Outcome == outcome {
			got = rec
			return true
		}
		return false
	})
	return got
}

func step5WaitJudgeAbstain(t *testing.T, ctx context.Context, st store.Store, unitID, judgeAddr, resourceKey, reason string) engine.JudgeTelemetryRecord {
	t.Helper()
	var got engine.JudgeTelemetryRecord
	step5Until(t, ctx, fmt.Sprintf("judge abstention %q for %s", reason, resourceKey), func() bool {
		rec, ok := step5ReadJudgeRecord(ctx, st, unitID, judgeAddr, resourceKey)
		if ok && rec.Outcome == protocol.JudgeOutcomeAbstain && strings.Contains(rec.ErrorMessage, reason) {
			got = rec
			return true
		}
		return false
	})
	return got
}

func step5ReadGateState(ctx context.Context, st store.Store, unitID, addr, key string, incarnation uint64) (gatedomain.GateState, bool) {
	sm, err := st.StateManager("gate", step5ActorIDWithInc(unitID, addr, key, incarnation))
	if err != nil {
		return gatedomain.GateState{}, false
	}
	var state gatedomain.GateState
	if err := sm.Get(ctx, gategen.KeyGateDomainState, &state); err != nil {
		return gatedomain.GateState{}, false
	}
	return state, true
}

func step5ReadTimeoutState(ctx context.Context, st store.Store, unitID, addr, key string, incarnation uint64) (timeoutdomain.TimeoutState, bool) {
	sm, err := st.StateManager("timeout", step5ActorIDWithInc(unitID, addr, key, incarnation))
	if err != nil {
		return timeoutdomain.TimeoutState{}, false
	}
	var state timeoutdomain.TimeoutState
	if err := sm.Get(ctx, timeoutgen.KeyTimeoutDomainState, &state); err != nil {
		return timeoutdomain.TimeoutState{}, false
	}
	return state, true
}

func step5RemindersFor(ctx context.Context, st store.Store, actorType, actorID string) ([]store.ReminderRecord, error) {
	reminders, err := st.ListDueReminders(ctx, time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		return nil, err
	}
	out := make([]store.ReminderRecord, 0, len(reminders))
	for _, rec := range reminders {
		if rec.ActorType == actorType && rec.ActorID == actorID {
			out = append(out, rec)
		}
	}
	return out, nil
}

type step5ReflexRecord struct {
	ActorID   string
	Persisted reflexgen.PersistedReflexDomain
}

func step5ReflexActorsForUnit(t *testing.T, ctx context.Context, st store.Store, unitID string) []step5ReflexRecord {
	t.Helper()
	ids, err := st.ListActors(ctx, "reflex")
	if err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("%d:%s|", len(unitID), unitID)
	out := make([]step5ReflexRecord, 0)
	for _, id := range ids {
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		sm, err := st.StateManager("reflex", id)
		if err != nil {
			t.Fatal(err)
		}
		var persisted reflexgen.PersistedReflexDomain
		if err := sm.Get(ctx, reflexgen.KeyReflexDomainState, &persisted); err != nil {
			continue
		}
		out = append(out, step5ReflexRecord{ActorID: id, Persisted: persisted})
	}
	return out
}

func step5ListActions(t *testing.T, d *step5Daemon, query string) []engine.ActionSnapshot {
	t.Helper()
	status, body := d.request(t, http.MethodGet, "/api/v1/actions?"+query, nil, false)
	if status != http.StatusOK {
		t.Fatalf("actions %s status=%d body=%s", query, status, body)
	}
	actions, ok := step5DecodeOK[[]engine.ActionSnapshot](body)
	if !ok {
		t.Fatalf("decode actions %s: %s", query, body)
	}
	return actions
}

func step5ShadowSummary(t *testing.T, d *step5Daemon, unitID string, asAgent bool) (int, []shadow.ShadowSummary, []byte) {
	t.Helper()
	path := "/api/v1/shadow/summary"
	if unitID != "" {
		path += "?unit_id=" + url.QueryEscape(unitID)
	}
	status, body := d.request(t, http.MethodGet, path, nil, asAgent)
	if status != http.StatusOK {
		return status, nil, body
	}
	summaries, ok := step5DecodeOK[[]shadow.ShadowSummary](body)
	if !ok {
		t.Fatalf("decode shadow summaries: %s", body)
	}
	return status, summaries, body
}

func step5WaitShadowCompared(t *testing.T, d *step5Daemon, unitID, shadowJudge string, want int64) []shadow.ShadowDiffRecord {
	t.Helper()
	step5Until(t, d.ctx, fmt.Sprintf("shadow compared %s/%s = %d", unitID, shadowJudge, want), func() bool {
		status, summaries, _ := step5ShadowSummary(t, d, unitID, false)
		if status != http.StatusOK {
			return false
		}
		for _, summary := range summaries {
			if summary.ShadowJudge == shadowJudge && summary.TotalCompared >= want {
				return true
			}
		}
		return false
	})
	status, body := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id="+url.QueryEscape(unitID), nil, false)
	if status != http.StatusOK {
		t.Fatalf("shadow diffs status=%d body=%s", status, body)
	}
	diffs, ok := step5DecodeOK[[]shadow.ShadowDiffRecord](body)
	if !ok {
		t.Fatalf("decode shadow diffs: %s", body)
	}
	return diffs
}

// ---- Slice 052 QC regression helpers ----

func step5StartTypesafe(t *testing.T) (*step5Typesafe, *httptest.Server) {
	t.Helper()
	fake := &step5Typesafe{idx: map[int64]int64{}}
	srv := httptest.NewServer(http.HandlerFunc(fake.serveHTTP))
	t.Cleanup(srv.Close)
	return fake, srv
}

type step5Env struct {
	github *step5GitHub
	opts   cli.Options
	state  string
	d      *step5Daemon
}

func step5NewEnv(t *testing.T, mutate func(*cli.Options)) *step5Env {
	t.Helper()
	return step5NewEnvWithGitHub(t, newStep5GitHub(t), mutate)
}

func step5Options(t *testing.T, github *step5GitHub) cli.Options {
	t.Helper()
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{
		"gh":       "fixture-gh-token",
		"typesafe": "fixture-typesafe-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	transport := &step5LoopbackTransport{base: &http.Transport{Proxy: nil}}
	t.Cleanup(transport.CloseIdleConnections)
	return cli.Options{
		Providers: step5DefaultProviders(t, &step5GitHubProvider{Provider: githubprovider.NewProvider()}),
		Secrets:   secrets,
		HTTPClient: &http.Client{
			Transport:     transport,
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func step5NewEnvWithGitHub(t *testing.T, github *step5GitHub, mutate func(*cli.Options)) *step5Env {
	t.Helper()
	opts := step5Options(t, github)
	if mutate != nil {
		mutate(&opts)
	}
	state := t.TempDir()
	d := step5StartDaemon(t, opts, state)
	step5CreateDirs(t, d)
	return &step5Env{github: github, opts: opts, state: state, d: d}
}

func (e *step5Env) addUnit(t *testing.T, id, dir, source string) {
	t.Helper()
	step5AddUnit(t, e.opts, e.state, id, dir, source)
	step5WaitUnitLoaded(t, e.d, id)
}

func (e *step5Env) openStore(t *testing.T) store.Store {
	t.Helper()
	st := step5OpenStore(t, e.state)
	t.Cleanup(func() { _ = st.Close() })
	return st
}

type step5FaultController struct {
	failDir  atomic.Bool
	dirReads atomic.Int64
}

type step5FaultStore struct {
	store.Store
	ctrl *step5FaultController
	path string
}

func (s *step5FaultStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	if s.path == path && s.ctrl.failDir.Load() {
		s.ctrl.dirReads.Add(1)
		return store.DirectoryRecord{}, false, errors.New("step5: injected directory metadata read error")
	}
	return s.Store.GetDirectory(ctx, path)
}

func step5FaultRegistry(t *testing.T, ctrl *step5FaultController, path string) *store.Registry {
	t.Helper()
	baseReg := cli.DefaultStoreRegistry()
	reg := cli.DefaultStoreRegistry()
	err := reg.Register("sqlite", func(ctx context.Context, dsn string) (store.Store, error) {
		base, openErr := baseReg.Open(ctx, "sqlite", dsn)
		if openErr != nil {
			return nil, openErr
		}
		return &step5FaultStore{Store: base, ctrl: ctrl, path: path}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func step5SignalBlock(signalType, baseURL, pollInterval, generation string) string {
	if pollInterval == "" {
		pollInterval = "20ms"
	}
	generationLine := ""
	if strings.TrimSpace(generation) != "" {
		generationLine = fmt.Sprintf("\n  generation = %q", generation)
	}
	return fmt.Sprintf(`
signal %q "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = %q%s
}
`, signalType, baseURL, pollInterval, generationLine)
}

func step5MatchRoute(judgeAddr string) string {
	return fmt.Sprintf(`match_answer(%s.answer, { min_prob = 0.70 }, { bug_report = "auto_fix", uncertain = "needs_human" })`, judgeAddr)
}

func step5ChoiceReflexes(prefix, judgeAddr, githubURL, autoBody, brakeBody string) string {
	route := step5MatchRoute(judgeAddr)
	return step5GitHubReflex(prefix+"_auto", judgeAddr+".completed", route+` == "auto_fix"`, autoBody, githubURL) +
		step5GitHubReflex(prefix+"_brake", judgeAddr+".completed", route+` == "needs_human"`, brakeBody, githubURL)
}

func step5EndpointHCL(githubURL, typesafeURL, generation string, invalid bool) string {
	provider := step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel)
	if invalid {
		provider += step5TypesafeProvider(typesafeURL, "broken", "external_cloud", step5ShadowModel)
	}
	judge := fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_opened.incoming
  when = self.event.issue_number >= 101 && self.event.issue_number <= 103
  text = self.event.body
  criteria = "endpoint binding test"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel)
	if invalid {
		judge += fmt.Sprintf(`
judge "typesafe_choice" "bad_shadow" {
  provider = provider.typesafe.broken
  on = signal.github_issue_opened.incoming
  when = self.event.issue_number == 103
  text = self.event.body
  criteria = "bad shadow"
  options = ["bug_report", "question"]
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.missing"
}
`, step5ShadowModel)
	}
	return provider + step5SignalBlock("github_issue_opened", githubURL, "20ms", generation) + judge +
		step5ChoiceReflexes("endpoint", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

func step5ShadowUnitHCL(githubURL, primaryURL, shadowURL, whenExpr, shadowWhen, shadowText, shadowCriteria, shadowOptions string) string {
	if shadowWhen == "" {
		shadowWhen = whenExpr
	}
	if shadowText == "" {
		shadowText = "self.event.body"
	}
	if shadowCriteria == "" {
		shadowCriteria = "shadow criteria"
	}
	if shadowOptions == "" {
		shadowOptions = `["bug_report", "question"]`
	}
	primaryCriteria := "primary criteria"
	if whenExpr == "" {
		whenExpr = "true"
	}
	return step5TypesafeProvider(primaryURL, "", "external_cloud", step5PrimaryModel) +
		step5TypesafeProvider(shadowURL, "candidate", "external_cloud", step5ShadowModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = %s
  text = self.event.body
  criteria = %q
  options = ["bug_report", "question"]
  model = %q
}

judge "typesafe_choice" "shadow_triage" {
  provider = provider.typesafe.candidate
  on = signal.github_issue_comment.incoming
  when = %s
  text = %s
  criteria = %q
  options = %s
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}
`, whenExpr, primaryCriteria, step5PrimaryModel, shadowWhen, shadowText, shadowCriteria, shadowOptions, step5ShadowModel) +
		step5ChoiceReflexes("shadow", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

func step5CacheUnitHCL(githubURL, typesafeURL, whenExpr, criteria string) string {
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = %s
  text = self.event.body
  criteria = %q
  options = ["bug_report", "question"]
  model = %q
}
`, whenExpr, criteria, step5PrimaryModel) +
		step5ChoiceReflexes("cache", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

func step5SinkUnitHCL(githubURL, typesafeURL string, issue int64, body string) string {
	route := step5MatchRoute("judge.typesafe_choice.triage")
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == %d
  text = self.event.body
  criteria = "sink triage"
  options = ["bug_report", "question"]
  model = %q
}
`, issue, step5PrimaryModel) +
		step5GitHubReflex("sink", "judge.typesafe_choice.triage.completed", route+` == "auto_fix"`, body, githubURL)
}

func step5DupUnitHCL(githubURL, typesafeURL, body string) string {
	route := step5MatchRoute("judge.typesafe_choice.triage")
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 91
  text = self.event.body
  criteria = "duplicate plan triage"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel) +
		step5GitHubReflex("sink", "judge.typesafe_choice.triage.completed", route+` == "auto_fix"`, body, githubURL)
}

func step5NineShadowHCL(githubURL, primaryURL string, shadowURLs []string) string {
	providers := step5TypesafeProvider(primaryURL, "", "external_cloud", step5PrimaryModel)
	shadowJudges := ""
	for i, shadowURL := range shadowURLs {
		alias := fmt.Sprintf("c%d", i)
		providers += step5TypesafeProvider(shadowURL, alias, "external_cloud", step5ShadowModel)
		shadowJudges += fmt.Sprintf(`
judge "typesafe_choice" "shadow_%d" {
  provider = provider.typesafe.%s
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 60
  text = self.event.body
  criteria = "shadow target %d"
  options = ["bug_report", "question"]
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}
`, i, alias, i, step5ShadowModel)
	}
	return providers + step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 60
  text = self.event.body
  criteria = "nine shadow primary"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel) + shadowJudges +
		step5ChoiceReflexes("nine", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

func step5MetadataShadowHCL(githubURL, primaryURL, shadowURL string) string {
	return step5TypesafeProvider(primaryURL, "", "external_cloud", step5PrimaryModel) +
		step5TypesafeProvider(shadowURL, "candidate", "trusted_private", step5ShadowModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 61
  text = self.event.body
  criteria = "metadata primary"
  options = ["bug_report", "question"]
  model = %q
}

judge "typesafe_choice" "shadow_triage" {
  provider = provider.typesafe.candidate
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 61
  text = self.event.body
  criteria = "metadata shadow"
  options = ["bug_report", "question"]
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}
`, step5PrimaryModel, step5ShadowModel) +
		step5ChoiceReflexes("metadata", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

func step5WireRedactHCL(githubURL, typesafeURL string) string {
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + `
locals {
  fixture_secret = "${"gh"}${"p_secret1234567890abcdef"}"
}
` + fmt.Sprintf(`
judge "typesafe_choice" "choice_probe" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 401
  text = "static choice diagnostic ${local.fixture_secret}"
  criteria = self.event.body
  options = ["bug_report", "question"]
  model = %q
}

judge "typesafe_choice" "shadow_probe" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 401
  text = "static shadow diagnostic ${local.fixture_secret}"
  criteria = self.event.body
  options = ["bug_report", "question"]
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.choice_probe"
}

judge "typesafe_noul" "noul_probe" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 402
  text = "static noul diagnostic ${local.fixture_secret}"
  criteria = "noul dynamic questions"
  questions = { leak = self.event.body }
  model = %q
}
`, step5PrimaryModel, step5PrimaryModel, step5PrimaryModel)
}

func step5CommentEventID(g *step5GitHub, unitID string, issue, commentID int64) string {
	updated := g.base.Add(time.Duration(commentID) * time.Second).UTC()
	eventID := fmt.Sprintf("github_issue_comment:acme/nerv#%d:%d:%d", issue, commentID, updated.UnixNano())
	if unitID == "" {
		return eventID
	}
	return unitID + ":" + eventID
}

func step5ShadowDiffSummary(t *testing.T, d *step5Daemon, unitID, shadowJudge string) (shadow.ShadowSummary, bool) {
	t.Helper()
	status, summaries, _ := step5ShadowSummary(t, d, unitID, false)
	if status != http.StatusOK {
		return shadow.ShadowSummary{}, false
	}
	for _, summary := range summaries {
		if summary.ShadowJudge == shadowJudge {
			return summary, true
		}
	}
	return shadow.ShadowSummary{}, false
}

func step5ShadowDiffs(t *testing.T, d *step5Daemon, unitID string) []shadow.ShadowDiffRecord {
	t.Helper()
	status, body := d.request(t, http.MethodGet, "/api/v1/shadow/diffs?unit_id="+url.QueryEscape(unitID), nil, false)
	if status != http.StatusOK {
		t.Fatalf("shadow diffs status=%d body=%s", status, body)
	}
	diffs, ok := step5DecodeOK[[]shadow.ShadowDiffRecord](body)
	if !ok {
		t.Fatalf("decode shadow diffs: %s", body)
	}
	return diffs
}

func step5FencedPublicHCL(githubURL, typesafeURL string) string {
	route := step5MatchRoute("judge.typesafe_choice.fenced_triage")
	return step5TypesafeProvider(typesafeURL, "", "external_cloud", step5PrimaryModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "fenced_triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 32 || self.event.issue_number == 33
  text = self.event.body
  criteria = "fenced public triage"
  options = ["bug_report", "question"]
  model = %q
}
`, step5PrimaryModel) +
		step5GitHubReflex("fenced_action", "judge.typesafe_choice.fenced_triage.completed", route+` == "auto_fix"`, "fenced-public-ran", githubURL)
}

func step5PrivateShadowHCL(githubURL, primaryURL, shadowURL string) string {
	return step5TypesafeProvider(primaryURL, "", "trusted_private", step5PrimaryModel) +
		step5TypesafeProvider(shadowURL, "candidate", "trusted_private", step5ShadowModel) +
		step5GitHubSignal(githubURL) + fmt.Sprintf(`
judge "typesafe_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 41
  text = self.event.body
  criteria = "private primary criteria"
  options = ["bug_report", "question"]
  model = %q
}

judge "typesafe_choice" "shadow_triage" {
  provider = provider.typesafe.candidate
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 41
  text = self.event.body
  criteria = "private shadow criteria"
  options = ["bug_report", "question"]
  model = %q
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}
`, step5PrimaryModel, step5ShadowModel) +
		step5ChoiceReflexes("private_shadow", "judge.typesafe_choice.triage", githubURL, "auto_fix", "brake")
}

// TestStep5CLI_QC_Regressions locks in the Slice 052 review findings
// (QC-001 through QC-009). Each subtest boots its own SQLite-backed daemon and
// loopback-only fakes so failures stay isolated.
func TestStep5CLI_QC_Regressions(t *testing.T) {
	t.Parallel()

	t.Run("qc001_bindings_cold_and_cutover", func(t *testing.T) {
		t.Parallel()
		github := newStep5GitHub(t)
		tsA, srvA := step5StartTypesafe(t)
		tsB, srvB := step5StartTypesafe(t)
		tsA.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		tsB.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		opts := step5Options(t, github)
		state := t.TempDir()
		step5SeedDirs(t, state)
		github.seedIssue(101, "cold first poll high confidence")
		step5AddUnit(t, opts, state, "cold-unit", "/ops/ci", step5EndpointHCL(github.server.URL, srvA.URL, "v1", false))
		d := step5StartDaemon(t, opts, state)

		step5Until(t, d.ctx, "cold load first poll routes via endpoint A", func() bool {
			return github.countPosts(101, "auto_fix") == 1
		})
		if got := github.countPosts(101, "brake"); got != 0 {
			t.Fatalf("cold load produced a false safety brake %d times", got)
		}
		if len(tsA.snapshot()) != 1 || len(tsB.snapshot()) != 0 {
			t.Fatalf("cold load judge calls A=%d B=%d, want 1/0", len(tsA.snapshot()), len(tsB.snapshot()))
		}

		// #102 is only visible to the v2 collector's first poll.
		github.seedIssueGen(102, "v2 first poll high confidence", "v2")
		status, body := d.request(t, http.MethodPut, "/api/v1/units/cold-unit/source", map[string]string{
			"confirm_unit_id": "cold-unit",
			"reason":          "qc001 v2 endpoint cutover",
			"source_hcl":      step5EndpointHCL(github.server.URL, srvB.URL, "v2", false),
		}, false)
		if status != http.StatusOK {
			t.Fatalf("v2 cutover status=%d body=%s", status, body)
		}
		step5Until(t, d.ctx, "v2 first poll routes via endpoint B", func() bool {
			return github.countPosts(102, "auto_fix") == 1
		})
		if got := github.countPosts(102, "brake"); got != 0 {
			t.Fatalf("v2 cutover produced a false safety brake %d times", got)
		}
		bHits := 0
		for _, req := range tsB.snapshot() {
			if strings.Contains(req.Text, "v2 first poll") {
				bHits++
			}
		}
		if bHits != 1 {
			t.Fatalf("endpoint B received v2 first-poll event %d times, want 1", bHits)
		}
		for _, req := range tsA.snapshot() {
			if strings.Contains(req.Text, "v2 first poll") {
				t.Fatalf("retired endpoint A received v2 event: %+v", req)
			}
		}

		// Reject an invalid v3 config; endpoint B must remain active.
		status, body = d.request(t, http.MethodPut, "/api/v1/units/cold-unit/source", map[string]string{
			"confirm_unit_id": "cold-unit",
			"reason":          "qc001 invalid v3 must be rejected",
			"source_hcl":      step5EndpointHCL(github.server.URL, srvB.URL, "v3", true),
		}, false)
		if status == http.StatusOK {
			t.Fatalf("invalid v3 config was accepted: body=%s", body)
		}
		github.seedIssueGen(103, "v2 still active after rejected v3", "v2")
		step5Until(t, d.ctx, "endpoint B still runs after rejected v3", func() bool {
			return github.countPosts(103, "auto_fix") == 1
		})
		if got := github.countPosts(103, "brake"); got != 0 {
			t.Fatalf("rejected v3 produced a false safety brake %d times", got)
		}
		postV3Hits := 0
		for _, req := range tsB.snapshot() {
			if strings.Contains(req.Text, "v2 still active after rejected v3") {
				postV3Hits++
			}
		}
		if postV3Hits != 1 {
			t.Fatalf("endpoint B received post-v3 event %d times, want 1", postV3Hits)
		}
	})

	t.Run("qc002_shadow_does_not_block_primary", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		primary, primarySrv := step5StartTypesafe(t)
		shadow, shadowSrv := step5StartTypesafe(t)
		primary.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		release50 := make(chan struct{})
		started50 := make(chan struct{}, 1)
		shadow.setOverride(func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool) {
			if strings.Contains(req.Text, "block-candidate-50") {
				started50 <- struct{}{}
				select {
				case <-release50:
				case <-ctx.Done():
				}
			}
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.05, "question": 0.95}}, 0, true
		})
		env.addUnit(t, "wait-unit", "/ops/ci", step5ShadowUnitHCL(
			env.github.server.URL, primarySrv.URL, shadowSrv.URL,
			"self.event.issue_number == 50 || self.event.issue_number == 51", "", "", "", ""))

		env.github.seed(50, "block-candidate-50 primary-returns-091")
		select {
		case <-started50:
		case <-time.After(5 * time.Second):
			t.Fatal("candidate HTTP call did not start")
		}
		step5Until(t, env.d.ctx, "primary route executes before candidate release", func() bool {
			return env.github.countPosts(50, "auto_fix") == 1
		})
		if got := env.github.countPosts(50, "brake"); got != 0 {
			t.Fatalf("brake executed %d times while candidate held, want 0", got)
		}
		st := env.openStore(t)
		step5WaitJudgeOutcome(t, env.d.ctx, st, "wait-unit", "judge.typesafe_choice.triage", "acme/nerv#50", protocol.JudgeOutcomeAnswered)
		close(release50)
		step5WaitShadowCompared(t, env.d, "wait-unit", "judge.typesafe_choice.shadow_triage", 1)
		if got := env.github.countPosts(50, "brake"); got != 0 {
			t.Fatalf("brake executed %d times after candidate release, want 0", got)
		}

		// Hold a live candidate call and cancel the daemon; shutdown must drain it.
		release51 := make(chan struct{})
		started51 := make(chan struct{}, 1)
		canceled51 := make(chan struct{}, 1)
		shadow.setOverride(func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool) {
			if strings.Contains(req.Text, "block-candidate-51") {
				started51 <- struct{}{}
				select {
				case <-release51:
				case <-ctx.Done():
					canceled51 <- struct{}{}
				}
			}
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.05, "question": 0.95}}, 0, true
		})
		env.github.seed(51, "block-candidate-51 primary-returns-091")
		select {
		case <-started51:
		case <-time.After(5 * time.Second):
			t.Fatal("second candidate HTTP call did not start")
		}
		step5Until(t, env.d.ctx, "primary route executes while second candidate held", func() bool {
			return env.github.countPosts(51, "auto_fix") == 1
		})
		elapsed := env.d.stop(t)
		select {
		case <-canceled51:
		case <-time.After(time.Second):
			t.Fatal("candidate request was not canceled during daemon shutdown")
		}
		if elapsed >= 2*time.Second {
			t.Fatalf("shutdown with live candidate work took %s, want < 2s", elapsed)
		}
	})

	t.Run("qc003_shadow_honors_compiled_rules", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		primary, primarySrv := step5StartTypesafe(t)
		candidate, candidateSrv := step5StartTypesafe(t)
		primary.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		candidate.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"question": 0.90, "bug_report": 0.05, "other": 0.05}}, 0, true
		})
		env.addUnit(t, "rules-unit", "/ops/ci", step5ShadowUnitHCL(
			env.github.server.URL, primarySrv.URL, candidateSrv.URL,
			"self.event.issue_number == 39 || self.event.issue_number == 40",
			"self.event.issue_number == 40",
			`"candidate::${self.event.body}"`,
			"candidate criteria",
			`["question", "bug_report", "other"]`))
		env.github.seed(39, "body thirty nine")
		env.github.seed(40, "body forty")
		step5Until(t, env.d.ctx, "primary routes both #39 and #40", func() bool {
			return env.github.countPosts(39, "auto_fix") == 1 && env.github.countPosts(40, "auto_fix") == 1
		})
		step5WaitShadowCompared(t, env.d, "rules-unit", "judge.typesafe_choice.shadow_triage", 1)

		candidateReqs := candidate.snapshot()
		if len(candidateReqs) != 1 {
			t.Fatalf("candidate received %d requests, want only #40: %+v", len(candidateReqs), candidateReqs)
		}
		got := candidateReqs[0]
		if got.Text != "candidate::body forty" {
			t.Fatalf("candidate text = %q, want %q", got.Text, "candidate::body forty")
		}
		if got.Criteria != "candidate criteria" {
			t.Fatalf("candidate criteria = %q, want %q", got.Criteria, "candidate criteria")
		}
		if want := []string{"question", "bug_report", "other"}; !slices.Equal(got.Options, want) {
			t.Fatalf("candidate options = %v, want %v", got.Options, want)
		}
		if strings.Contains(got.Text, "thirty nine") {
			t.Fatalf("candidate evaluated #39 despite predicate: %+v", got)
		}
		primaryReqs := primary.snapshot()
		if len(primaryReqs) != 2 {
			t.Fatalf("primary received %d requests, want 2", len(primaryReqs))
		}
		for _, req := range primaryReqs {
			if req.Criteria != "primary criteria" || !slices.Equal(req.Options, []string{"bug_report", "question"}) {
				t.Fatalf("primary request altered: %+v", req)
			}
		}
		time.Sleep(100 * time.Millisecond)
		if env.github.countPosts(39, "auto_fix") != 1 || env.github.countPosts(40, "auto_fix") != 1 {
			t.Fatalf("primary behavior changed: #39=%d #40=%d", env.github.countPosts(39, "auto_fix"), env.github.countPosts(40, "auto_fix"))
		}
	})

	t.Run("qc004_queued_shadow_reauthorized", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		primary, primarySrv := step5StartTypesafe(t)
		primary.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		const targets = 9
		shadows := make([]*step5Typesafe, targets)
		shadowSrvs := make([]*httptest.Server, targets)
		shadowURLs := make([]string, targets)
		for i := 0; i < targets; i++ {
			shadows[i], shadowSrvs[i] = step5StartTypesafe(t)
			shadowURLs[i] = shadowSrvs[i].URL
		}
		releases := make([]chan struct{}, targets)
		started := make(chan int, targets)
		for i := 0; i < targets; i++ {
			releases[i] = make(chan struct{})
			idx := i
			shadows[idx].setOverride(func(ctx context.Context, _ step5TypeRequest) (map[string]any, int, bool) {
				started <- idx
				select {
				case <-releases[idx]:
				case <-ctx.Done():
				}
				return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
			})
		}
		env.addUnit(t, "queue-unit", "/ops/ci", step5NineShadowHCL(env.github.server.URL, primarySrv.URL, shadowURLs))
		env.github.seed(60, "nine shadow targets exhaust pool")
		admitted := make(map[int]bool, targets-1)
		firstAdmitted := -1
		for i := 0; i < 8; i++ {
			select {
			case idx := <-started:
				if admitted[idx] {
					t.Fatalf("shadow target %d started twice before any slot freed", idx)
				}
				admitted[idx] = true
				if firstAdmitted < 0 {
					firstAdmitted = idx
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("only %d of 8 admitted shadow calls started", i)
			}
		}
		queued := -1
		for i := 0; i < targets; i++ {
			if !admitted[i] {
				queued = i
				break
			}
		}
		if queued < 0 {
			t.Fatal("expected one shadow target to remain queued")
		}
		select {
		case idx := <-started:
			t.Fatalf("shadow target %d admitted while all 8 slots were occupied", idx)
		case <-time.After(100 * time.Millisecond):
		}
		if got := len(shadows[queued].snapshot()); got != 0 {
			t.Fatalf("queued target %d received %d requests while all 8 slots were occupied, want 0", queued, got)
		}
		status, body := env.d.request(t, http.MethodPatch, "/api/v1/directories/settings?path=%2Fops%2Fci", map[string]any{
			"visibility":  "public",
			"vault_fence": true,
		}, false)
		if status != http.StatusOK {
			t.Fatalf("enable VaultFence status=%d body=%s", status, body)
		}
		close(releases[firstAdmitted])
		step5WaitShadowCompared(t, env.d, "queue-unit", fmt.Sprintf("judge.typesafe_choice.shadow_%d", firstAdmitted), 1)
		queuedJudge := fmt.Sprintf("judge.typesafe_choice.shadow_%d", queued)
		step5Until(t, env.d.ctx, "queued ninth shadow settled", func() bool {
			summary, ok := step5ShadowDiffSummary(t, env.d, "queue-unit", queuedJudge)
			return ok && summary.TotalCompared >= 1
		})
		for _, diff := range step5ShadowDiffs(t, env.d, "queue-unit") {
			if diff.ShadowJudge == queuedJudge && diff.ShadowOutcome == protocol.JudgeOutcomeAnswered {
				t.Fatalf("queued ninth shadow %s was answered despite VaultFence: %+v", queuedJudge, diff)
			}
		}
		for i := 0; i < targets; i++ {
			if i == firstAdmitted || i == queued {
				continue
			}
			close(releases[i])
		}
		for i := 0; i < targets; i++ {
			if i == queued {
				continue
			}
			step5WaitShadowCompared(t, env.d, "queue-unit", fmt.Sprintf("judge.typesafe_choice.shadow_%d", i), 1)
		}
		if got := len(shadows[queued].snapshot()); got != 0 {
			t.Fatalf("queued target %d eventually reached HTTP %d times, want 0", queued, got)
		}
	})

	t.Run("qc004_shadow_metadata_error_fail_closed", func(t *testing.T) {
		t.Parallel()
		ctrl := &step5FaultController{}
		github := newStep5GitHub(t)
		opts := step5Options(t, github)
		opts.StoreRegistry = step5FaultRegistry(t, ctrl, "/ops/ci")
		state := t.TempDir()
		d := step5StartDaemon(t, opts, state)
		step5CreateDirs(t, d)
		primary, primarySrv := step5StartTypesafe(t)
		shadowFake, shadowSrv := step5StartTypesafe(t)
		primary.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			ctrl.failDir.Store(true)
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		step5AddUnit(t, opts, state, "metadata-unit", "/ops/ci", step5MetadataShadowHCL(github.server.URL, primarySrv.URL, shadowSrv.URL))
		step5WaitUnitLoaded(t, d, "metadata-unit")
		github.seed(61, "trusted metadata failure event")
		step5Until(t, d.ctx, "primary route executes before metadata fault", func() bool {
			return github.countPosts(61, "auto_fix") == 1
		})
		step5Until(t, d.ctx, "shadow metadata read exercised and denied", func() bool {
			return ctrl.dirReads.Load() > 0
		})
		directStore := step5OpenStore(t, state)
		defer func() { _ = directStore.Close() }()
		directRecorder := shadow.NewRecorder(directStore)
		step5Until(t, d.ctx, "shadow metadata denial recorded durably", func() bool {
			summaries, err := directRecorder.ListSummaries(d.ctx, []string{"metadata-unit"})
			if err != nil {
				return false
			}
			for _, summary := range summaries {
				if summary.ShadowJudge == "judge.typesafe_choice.shadow_triage" && summary.TotalCompared >= 1 {
					return true
				}
			}
			return false
		})
		// The injected directory error also affects REST directory authorization,
		// so clear it only after the denied comparison has been durably recorded.
		ctrl.failDir.Store(false)
		step5Until(t, d.ctx, "shadow metadata denial visible over REST", func() bool {
			summary, ok := step5ShadowDiffSummary(t, d, "metadata-unit", "judge.typesafe_choice.shadow_triage")
			return ok && summary.TotalCompared >= 1
		})
		if got := len(shadowFake.snapshot()); got != 0 {
			t.Fatalf("trusted shadow reached HTTP %d times despite metadata read error, want 0", got)
		}
		for _, diff := range step5ShadowDiffs(t, d, "metadata-unit") {
			if diff.ShadowOutcome == protocol.JudgeOutcomeAnswered {
				t.Fatalf("metadata-failed shadow was answered: %+v", diff)
			}
		}
	})

	t.Run("qc005_stale_shadow_generations_not_recorded", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		primaryA, primaryASrv := step5StartTypesafe(t)
		candidateA, candidateASrv := step5StartTypesafe(t)
		primaryB, primaryBSrv := step5StartTypesafe(t)
		candidateB, candidateBSrv := step5StartTypesafe(t)
		primaryA.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		primaryB.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		candidateB.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
		})
		candidateAStarted := make(chan struct{}, 1)
		releaseCandidateA := make(chan struct{})
		candidateA.setOverride(func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool) {
			if strings.Contains(req.Text, "stale-cutover-old") {
				candidateAStarted <- struct{}{}
				select {
				case <-releaseCandidateA:
				case <-ctx.Done():
				}
			}
			return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
		})
		whenExpr := "self.event.issue_number == 55 || self.event.issue_number == 56"
		env.addUnit(t, "stale-cutover", "/ops/ci", step5ShadowUnitHCL(
			env.github.server.URL, primaryASrv.URL, candidateASrv.URL,
			whenExpr, "", "", "", ""))
		env.github.seed(55, "stale-cutover-old")
		select {
		case <-candidateAStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("v1 shadow candidate did not start")
		}

		status, body := env.d.request(t, http.MethodPut, "/api/v1/units/stale-cutover/source", map[string]string{
			"confirm_unit_id": "stale-cutover",
			"reason":          "qc005 v2 cutover while v1 shadow in flight",
			"source_hcl": step5ShadowUnitHCL(
				env.github.server.URL, primaryBSrv.URL, candidateBSrv.URL,
				whenExpr, "", "", "", ""),
		}, false)
		if status != http.StatusOK {
			t.Fatalf("v2 cutover status=%d body=%s", status, body)
		}

		freshID := env.github.seed(56, "fresh-v2-event")
		step5WaitShadowCompared(t, env.d, "stale-cutover", "judge.typesafe_choice.shadow_triage", 1)
		close(releaseCandidateA)

		// The released v1 candidate response must not add a second summary count.
		settle := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(settle) {
			if summary, ok := step5ShadowDiffSummary(t, env.d, "stale-cutover", "judge.typesafe_choice.shadow_triage"); ok && summary.TotalCompared > 1 {
				t.Fatalf("stale v1 shadow comparison persisted after cutover: %+v", summary)
			}
			time.Sleep(10 * time.Millisecond)
		}
		diffs := step5ShadowDiffs(t, env.d, "stale-cutover")
		if len(diffs) != 1 {
			t.Fatalf("diffs after cutover = %+v, want only the fresh v2 event", diffs)
		}
		wantFresh := step5CommentEventID(env.github, "stale-cutover", 56, freshID)
		if diffs[0].EventID != wantFresh {
			t.Fatalf("diff event = %q, want fresh %q", diffs[0].EventID, wantFresh)
		}
		if len(candidateA.snapshot()) != 1 {
			t.Fatalf("v1 candidate calls = %d, want 1", len(candidateA.snapshot()))
		}

		// Same-resource supersession: a newer event on the same resource fences
		// the older in-flight primary/candidate pair.
		env2 := step5NewEnv(t, nil)
		primary, primarySrv := step5StartTypesafe(t)
		candidate, candidateSrv := step5StartTypesafe(t)
		primary.setOverride(func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool) {
			if strings.Contains(req.Text, "superseded-first-57") {
				select {
				case <-ctx.Done():
				case <-time.After(5 * time.Second):
				}
			}
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		candidate.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
		})
		primaryStarted := make(chan struct{}, 1)
		releaseFirstPrimary := make(chan struct{})
		primary.setOverride(func(ctx context.Context, req step5TypeRequest) (map[string]any, int, bool) {
			if strings.Contains(req.Text, "superseded-first-57") {
				primaryStarted <- struct{}{}
				select {
				case <-releaseFirstPrimary:
				case <-ctx.Done():
				}
			}
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		env2.addUnit(t, "stale-supersede", "/ops/ci", step5ShadowUnitHCL(
			env2.github.server.URL, primarySrv.URL, candidateSrv.URL,
			"self.event.issue_number == 57", "", "", "", ""))
		env2.github.seed(57, "superseded-first-57")
		select {
		case <-primaryStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("first superseded primary did not start")
		}
		secondID := env2.github.seed(57, "current-second-57")
		step5Until(t, env2.d.ctx, "newer same-resource event routes", func() bool {
			return env2.github.countPosts(57, "auto_fix") == 1
		})
		step5WaitShadowCompared(t, env2.d, "stale-supersede", "judge.typesafe_choice.shadow_triage", 1)
		var firstOpID string
		for _, req := range primary.snapshot() {
			if strings.Contains(req.Text, "superseded-first-57") {
				firstOpID = req.OperationID
				break
			}
		}
		if firstOpID == "" {
			t.Fatal("first superseded primary request missing operation ID")
		}
		close(releaseFirstPrimary)
		st2 := env2.openStore(t)
		step5Until(t, env2.d.ctx, "superseded primary audit marked stale", func() bool {
			rec, ok := step5ReadJudgeAudit(env2.d.ctx, st2, "stale-supersede", "judge.typesafe_choice.triage", "acme/nerv#57", firstOpID)
			return ok && rec.Outcome == protocol.JudgeOutcomeStale
		})

		settle = time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(settle) {
			if summary, ok := step5ShadowDiffSummary(t, env2.d, "stale-supersede", "judge.typesafe_choice.shadow_triage"); ok && summary.TotalCompared > 1 {
				t.Fatalf("superseded same-resource comparison persisted: %+v", summary)
			}
			time.Sleep(10 * time.Millisecond)
		}
		diffs2 := step5ShadowDiffs(t, env2.d, "stale-supersede")
		if len(diffs2) != 1 {
			t.Fatalf("same-resource diffs = %+v, want only the fresh event", diffs2)
		}
		wantSecond := step5CommentEventID(env2.github, "stale-supersede", 57, secondID)
		if diffs2[0].EventID != wantSecond {
			t.Fatalf("same-resource diff event = %q, want %q", diffs2[0].EventID, wantSecond)
		}
		for _, req := range candidate.snapshot() {
			if strings.Contains(req.Text, "superseded-first-57") {
				t.Fatalf("superseded event reached shadow candidate: %+v", req)
			}
		}
	})

	t.Run("qc006_judge_completion_unit_id_collision", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		ts, tsSrv := step5StartTypesafe(t)
		ts.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		env.addUnit(t, "triage", "/ops/ci", step5SinkUnitHCL(env.github.server.URL, tsSrv.URL, 90, "sink-A"))
		env.addUnit(t, "judge.completed", "/ops/ci", step5SinkUnitHCL(env.github.server.URL, tsSrv.URL, 93, "sink-B"))
		env.github.seed(90, "triage collision event")
		step5Until(t, env.d.ctx, "triage sink A fired once", func() bool {
			return env.github.countPosts(90, "sink-A") == 1
		})
		var triageAction engine.ActionSnapshot
		step5Until(t, env.d.ctx, "triage action durable", func() bool {
			for _, action := range step5ListActions(t, env.d, "unit_id=triage") {
				if action.UnitID == "triage" && action.OperationID != "" && action.EffectiveStatus == "succeeded" {
					triageAction = action
					return true
				}
			}
			return false
		})
		st := env.openStore(t)
		step5Until(t, env.d.ctx, "triage reflex actor owns operation", func() bool {
			for _, rec := range step5ReflexActorsForUnit(t, env.d.ctx, st, "triage") {
				if rec.Persisted.State.OperationID == triageAction.OperationID {
					return true
				}
			}
			return false
		})
		for _, rec := range step5ReflexActorsForUnit(t, env.d.ctx, st, "judge.completed") {
			if rec.Persisted.State.OperationID == triageAction.OperationID {
				t.Fatalf("judge.completed reflex actor stole triage operation %q", triageAction.OperationID)
			}
		}
		if got := env.github.countPosts(90, "sink-B"); got != 0 {
			t.Fatalf("sibling judge.completed sink received %d posts for triage event, want 0", got)
		}
		if got := env.github.countPosts(93, "sink-B"); got != 0 {
			t.Fatalf("sibling judge.completed sink received %d posts for its own issue, want 0", got)
		}
		for _, post := range env.github.postsSnapshot() {
			if strings.Contains(post.Body, "sink-B") {
				t.Fatalf("sibling judge.completed handler executed: %+v", post)
			}
		}

		// Identical compiled plans across two units must each resolve their own
		// persisted reflex actor for synthetic judge completions.
		env2 := step5NewEnv(t, nil)
		ts2, ts2Srv := step5StartTypesafe(t)
		ts2.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		identical := step5DupUnitHCL(env2.github.server.URL, ts2Srv.URL, "dup-sink")
		env2.addUnit(t, "dup-a", "/ops/ci", identical)
		env2.addUnit(t, "dup-b", "/ops/ci", identical)
		env2.github.seed(91, "identical plan event")
		step5Until(t, env2.d.ctx, "both identical-plan units post once", func() bool {
			return env2.github.countPosts(91, "dup-sink") == 2
		})
		st2 := env2.openStore(t)
		ops := make(map[string]string, 2)
		for _, unitID := range []string{"dup-a", "dup-b"} {
			var action engine.ActionSnapshot
			step5Until(t, env2.d.ctx, "identical-plan action for "+unitID, func() bool {
				for _, candidate := range step5ListActions(t, env2.d, "unit_id="+url.QueryEscape(unitID)) {
					if candidate.UnitID == unitID && candidate.OperationID != "" && candidate.EffectiveStatus == "succeeded" {
						action = candidate
						return true
					}
				}
				return false
			})
			ops[unitID] = action.OperationID
			step5Until(t, env2.d.ctx, "persisted reflex owner for "+unitID, func() bool {
				for _, rec := range step5ReflexActorsForUnit(t, env2.d.ctx, st2, unitID) {
					if rec.Persisted.State.OperationID == action.OperationID {
						return true
					}
				}
				return false
			})
		}
		if ops["dup-a"] == ops["dup-b"] {
			t.Fatalf("identical-plan units shared operation ID %q", ops["dup-a"])
		}
		other := map[string]string{"dup-a": ops["dup-b"], "dup-b": ops["dup-a"]}
		for _, unitID := range []string{"dup-a", "dup-b"} {
			for _, rec := range step5ReflexActorsForUnit(t, env2.d.ctx, st2, unitID) {
				if rec.Persisted.State.OperationID == other[unitID] {
					t.Fatalf("unit %s reflex actor owns sibling operation %q", unitID, other[unitID])
				}
			}
		}
	})

	t.Run("qc007_cached_primary_still_pairs_shadow", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		primary, primarySrv := step5StartTypesafe(t)
		candidate, candidateSrv := step5StartTypesafe(t)
		primary.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		candidate.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
		})
		env.addUnit(t, "cache-shadow-unit", "/ops/ci", step5ShadowUnitHCL(
			env.github.server.URL, primarySrv.URL, candidateSrv.URL,
			"self.event.issue_number == 62 || self.event.issue_number == 63",
			"", "", "", ""))
		firstID := env.github.seed(62, "same stock template text")
		step5WaitShadowCompared(t, env.d, "cache-shadow-unit", "judge.typesafe_choice.shadow_triage", 1)
		secondID := env.github.seed(63, "same stock template text")
		step5WaitShadowCompared(t, env.d, "cache-shadow-unit", "judge.typesafe_choice.shadow_triage", 2)

		diffs := step5ShadowDiffs(t, env.d, "cache-shadow-unit")
		if len(diffs) != 2 {
			t.Fatalf("diffs = %+v, want 2 comparisons for 2 distinct events", diffs)
		}
		wantFirst := step5CommentEventID(env.github, "cache-shadow-unit", 62, firstID)
		wantSecond := step5CommentEventID(env.github, "cache-shadow-unit", 63, secondID)
		got := map[string]bool{}
		for _, diff := range diffs {
			got[diff.EventID] = true
		}
		if !got[wantFirst] || !got[wantSecond] {
			t.Fatalf("diff event IDs = %v, want %q and %q", got, wantFirst, wantSecond)
		}
		if len(primary.snapshot()) != 1 {
			t.Fatalf("primary provider calls = %d for identical prompts, want 1 cache hit", len(primary.snapshot()))
		}
	})

	t.Run("qc008_cache_isolated_across_endpoint_cutover", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		tsA, srvA := step5StartTypesafe(t)
		tsB, srvB := step5StartTypesafe(t)
		tsA.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"bug_report": 0.91, "question": 0.09}}, 0, true
		})
		tsB.setOverride(func(context.Context, step5TypeRequest) (map[string]any, int, bool) {
			return map[string]any{"distribution": map[string]float64{"question": 0.95, "bug_report": 0.05}}, 0, true
		})
		const sharedCriteria = "shared cache criteria"
		env.addUnit(t, "cutover-cache", "/ops/ci", step5CacheUnitHCL(
			env.github.server.URL, srvA.URL, "self.event.issue_number == 71", sharedCriteria))
		env.addUnit(t, "isolated-cache", "/ops/ci", step5CacheUnitHCL(
			env.github.server.URL, srvA.URL, "self.event.issue_number == 72", sharedCriteria))

		env.github.seed(71, "same-text-T")
		env.github.seed(72, "same-text-T")
		step5Until(t, env.d.ctx, "both units prime endpoint A", func() bool {
			return env.github.countPosts(71, "auto_fix") == 1 && env.github.countPosts(72, "auto_fix") == 1
		})
		if got := len(tsA.snapshot()); got != 2 {
			t.Fatalf("endpoint A calls after priming two units = %d, want 2 isolated caches", got)
		}

		status, body := env.d.request(t, http.MethodPut, "/api/v1/units/cutover-cache/source", map[string]string{
			"confirm_unit_id": "cutover-cache",
			"reason":          "qc008 endpoint-only cutover",
			"source_hcl": step5CacheUnitHCL(
				env.github.server.URL, srvB.URL, "self.event.issue_number == 71", sharedCriteria),
		}, false)
		if status != http.StatusOK {
			t.Fatalf("endpoint-only cutover status=%d body=%s", status, body)
		}

		env.github.seed(71, "same-text-T")
		env.github.seed(72, "same-text-T")
		step5Until(t, env.d.ctx, "cutover unit uses endpoint B", func() bool {
			return env.github.countPosts(71, "auto_fix") == 1 && env.github.countPosts(71, "brake") == 1
		})
		step5Until(t, env.d.ctx, "isolated unit keeps cached endpoint A answer", func() bool {
			return env.github.countPosts(72, "auto_fix") == 2
		})
		if got := env.github.countPosts(72, "brake"); got != 0 {
			t.Fatalf("isolated unit picked up cutover endpoint answer %d times", got)
		}
		bReqs := tsB.snapshot()
		if len(bReqs) != 1 || bReqs[0].Text != "same-text-T" {
			t.Fatalf("endpoint B calls = %+v, want one request with text %q", bReqs, "same-text-T")
		}
		if got := len(tsA.snapshot()); got != 2 {
			t.Fatalf("endpoint A calls after cutover = %d, want unchanged 2 (isolated cache hit)", got)
		}
	})

	t.Run("qc009_wire_payload_redaction_all_fields", func(t *testing.T) {
		t.Parallel()
		env := step5NewEnv(t, nil)
		ts, srv := step5StartTypesafe(t)
		env.addUnit(t, "wire-redact-unit", "/ops/ci", step5WireRedactHCL(env.github.server.URL, srv.URL))
		const choiceSecret = "ghp_choicecredential1234567890"
		const noulSecret = "ghp_noulcredential1234567890"
		env.github.seed(401, "public issue body leaks "+choiceSecret+" here")
		env.github.seed(402, "public question value leaks "+noulSecret+" here")
		step5Until(t, env.d.ctx, "typesafe received primary, shadow, and noul prompts", func() bool {
			return len(ts.snapshot()) >= 3
		})

		for _, raw := range ts.rawSnapshot() {
			if strings.Contains(raw, choiceSecret) || strings.Contains(raw, noulSecret) || strings.Contains(raw, "ghp_") {
				t.Fatalf("raw typesafe body leaked credential: %s", raw)
			}
			if !strings.Contains(raw, "[REDACTED]") {
				t.Fatalf("raw typesafe body missing redaction marker: %s", raw)
			}
		}
		sawChoice, sawShadow, sawNoul := false, false, false
		for _, req := range ts.snapshot() {
			switch req.Kind {
			case "choice":
				if strings.Contains(req.Text, "static shadow diagnostic") {
					sawShadow = true
				} else {
					sawChoice = true
				}
				if strings.Contains(req.Criteria, "ghp_") || !strings.Contains(req.Criteria, "[REDACTED]") {
					t.Fatalf("choice criteria not redacted: %q", req.Criteria)
				}
			case "noul":
				sawNoul = true
				question := req.Questions["leak"]
				if strings.Contains(question, "ghp_") || !strings.Contains(question, "[REDACTED]") {
					t.Fatalf("noul event-derived question not redacted: %q", question)
				}
			}
		}
		if !sawChoice || !sawShadow || !sawNoul {
			t.Fatalf("typesafe saw choice=%v shadow=%v noul=%v, want primary, candidate, and noul exercised", sawChoice, sawShadow, sawNoul)
		}
	})
}
