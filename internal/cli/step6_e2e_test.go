package cli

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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	step6StoryKey     = "china_euv_supply_chain"
	step6StaticUnitID = "static"
	step6PeerUnitID   = "peer-unit"
)

// TestStep6CLI_MilestoneE2E exercises the Step 6 acceptance loop over a real
// `Execute server --dev` daemon, real SQLite, and loopback fake erya/r42
// services: continuous perception through cooldown, passive Dormant wake with
// unmatched blindspot sampling, virtual sensor coalescing, and cold restart.
func TestStep6CLI_MilestoneE2E(t *testing.T) {
	s := step6NewScenario(t)
	s.runProbe2(t)
	s.addWatch(t, step6PeerUnitID, step6PeerHCL(s.erya.fake.URL))
	s.waitForUnitLoaded(t, step6PeerUnitID)
	s.runProbe3(t)
	s.runProbe4(t)
}

// TestStep6CLI_CoalescedDeliveryObservesBeforeSink locks in the ordering
// required by shadow evaluation: pending shadow specs must be registered
// before the engine sink can synchronously dispatch the primary judge, while a
// transient sink retry must not register the same event twice.
func TestStep6CLI_CoalescedDeliveryObservesBeforeSink(t *testing.T) {
	sinkCalls := 0
	observed := 0
	delivery := &coalescedEventDelivery{
		unitID:      "unit-order",
		collectorID: "unit-order:github_issue_comment.incoming",
		label:       "github_issue_comment.incoming",
		observer: func(unitID, collectorID string, events []protocol.EventEnvelope) {
			observed++
			if sinkCalls != 0 {
				t.Errorf("shadow observer ran after sink call %d", sinkCalls)
			}
			if unitID != "unit-order" || collectorID != "unit-order:github_issue_comment.incoming" || len(events) != 1 {
				t.Errorf("observer args = unit %q collector %q events %d", unitID, collectorID, len(events))
			}
		},
		sink: func(context.Context, protocol.EventEnvelope) error {
			sinkCalls++
			if observed != 1 {
				t.Errorf("sink ran with observed=%d, want observer registered first", observed)
			}
			if sinkCalls == 1 {
				return errors.New("transient sink failure")
			}
			return nil
		},
	}
	raw := protocol.EventEnvelope{
		EventID:      "ev-order",
		RootEventIDs: []string{"ev-order"},
		ResourceKey:  "acme/nerv#40",
	}
	if !delivery.deliverRetry(context.Background(), raw) {
		t.Fatal("delivery retry did not recover after transient sink failure")
	}
	if observed != 1 || sinkCalls != 2 {
		t.Fatalf("after retry observed=%d sinkCalls=%d, want 1 and 2", observed, sinkCalls)
	}
	if !delivery.deliverRetry(context.Background(), raw) {
		t.Fatal("duplicate delivery unexpectedly failed")
	}
	if observed != 1 || sinkCalls != 2 {
		t.Fatalf("duplicate delivery observed=%d sinkCalls=%d, want unchanged 1 and 2", observed, sinkCalls)
	}
}

// TestStep6CLI_CoalescedDeliveryDedupBounded locks in QC-022: delivery and
// observer dedup caches stay bounded across long-lived subscriptions while
// retries inside the active window still avoid duplicate side effects.
func TestStep6CLI_CoalescedDeliveryDedupBounded(t *testing.T) {
	ctx := t.Context()
	var sinkCalls atomic.Int32
	var observerCalls atomic.Int32
	var failNext atomic.Bool
	delivery := &coalescedEventDelivery{
		unitID:      "unit-dedup",
		collectorID: "unit-dedup:signal.links",
		label:       "links",
		observer: func(string, string, []protocol.EventEnvelope) {
			observerCalls.Add(1)
		},
		sink: func(context.Context, protocol.EventEnvelope) error {
			sinkCalls.Add(1)
			if failNext.CompareAndSwap(true, false) {
				return errors.New("injected transient sink failure")
			}
			return nil
		},
	}

	failNext.Store(true)
	if !delivery.deliverRetry(ctx, step6RawEvent("retry-window", "erya_context_linked", "links", "story", `{}`)) {
		t.Fatal("delivery retry did not recover inside dedup window")
	}
	if got := sinkCalls.Load(); got != 2 {
		t.Fatalf("sink calls after retry = %d, want 2", got)
	}
	if got := observerCalls.Load(); got != 1 {
		t.Fatalf("observer calls after retry = %d, want 1", got)
	}

	var lastRaw protocol.EventEnvelope
	for i := 0; i < coalescedDeliveryDedupLimit+32; i++ {
		lastRaw = step6RawEvent(fmt.Sprintf("bulk-%d", i), "erya_context_linked", "links", "story", `{}`)
		if !delivery.deliverRetry(ctx, lastRaw) {
			t.Fatalf("bulk delivery %d failed", i)
		}
	}
	if got := len(delivery.seen); got > coalescedDeliveryDedupLimit {
		t.Fatalf("seen dedup cache = %d, want <= %d", got, coalescedDeliveryDedupLimit)
	}
	if got := len(delivery.observed); got > coalescedDeliveryDedupLimit {
		t.Fatalf("observed dedup cache = %d, want <= %d", got, coalescedDeliveryDedupLimit)
	}
	if got := len(delivery.seenOrder); got > coalescedDeliveryDedupLimit {
		t.Fatalf("seen dedup order = %d, want <= %d", got, coalescedDeliveryDedupLimit)
	}
	if got := len(delivery.observedOrder); got > coalescedDeliveryDedupLimit {
		t.Fatalf("observed dedup order = %d, want <= %d", got, coalescedDeliveryDedupLimit)
	}

	beforeSink := sinkCalls.Load()
	if !delivery.deliverRetry(ctx, lastRaw) {
		t.Fatal("duplicate recent delivery failed")
	}
	if got := sinkCalls.Load(); got != beforeSink {
		t.Fatalf("duplicate recent delivery called sink: %d -> %d", beforeSink, got)
	}

	failNext.Store(true)
	beforeSink = sinkCalls.Load()
	beforeObserver := observerCalls.Load()
	if !delivery.deliverRetry(ctx, step6RawEvent("retry-after-cap", "erya_context_linked", "links", "story", `{}`)) {
		t.Fatal("delivery retry after cache wrap did not recover")
	}
	if got := sinkCalls.Load() - beforeSink; got != 2 {
		t.Fatalf("sink calls after wrapped retry = %d, want 2", got)
	}
	if got := observerCalls.Load() - beforeObserver; got != 1 {
		t.Fatalf("observer calls after wrapped retry = %d, want 1", got)
	}
}

// TestStep6CLI_Adversarial maps the Stage 8 Slice 059 probes 2-5.
func TestStep6CLI_Adversarial(t *testing.T) {
	t.Run("probe2_erya_updates_and_neuron_cooldown", func(t *testing.T) {
		s := step6NewScenario(t)
		s.runProbe2(t)
	})
	t.Run("probe3_dormant_wake_and_blindspot", func(t *testing.T) {
		s := step6NewScenario(t)
		s.addWatch(t, step6PeerUnitID, step6PeerHCL(s.erya.fake.URL))
		s.waitForUnitLoaded(t, step6PeerUnitID)
		s.runProbe3(t)
	})
	t.Run("probe4_coalescing_and_sqlite_cold_restart", func(t *testing.T) {
		s := step6NewScenario(t)
		step6Until(t, t.Context(), 12*time.Second, "initial breakthrough starts research before peer joins", func() bool {
			return s.r42.count() == 1
		})
		s.addWatch(t, step6PeerUnitID, step6PeerHCL(s.erya.fake.URL))
		s.waitForUnitLoaded(t, step6PeerUnitID)
		step6Until(t, t.Context(), 6*time.Second, "initial static observation", func() bool {
			return s.erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-1") > 0
		})
		s.runProbe4(t)
	})
	t.Run("probe5_single_binary_and_cli_wiring", func(t *testing.T) {
		step6AssertSingleBinary(t)
		step6AssertCLIServerWiring(t)
	})
}

// TestStep6CLI_ResolvedUnitsSurviveRestart locks in QC-002: a resolved static
// unit and a resolved managed watch (whose HCL remains on disk) must not block
// daemon startup and must never restart collectors.
func TestStep6CLI_ResolvedUnitsSurviveRestart(t *testing.T) {
	t.Run("resolved_static_unit", func(t *testing.T) {
		erya := &step6Erya{}
		erya.fake = newStep6EryaServer(t, erya)
		erya.addEvent("evt-1", step6StoryKey, "breakthrough", "EU approves EUV supply chain funding")
		opts := step6NewOptions(t)
		state := t.TempDir()
		configDir := filepath.Join(state, "config")
		if err := os.MkdirAll(configDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(configDir, "static.nerv.hcl"), []byte(step6MinimalEryaHCL(erya.fake.URL)), 0o600); err != nil {
			t.Fatal(err)
		}
		dsn := filepath.Join(state, "nerv.db")
		args := step6ServerArgs(state, dsn, configDir)
		step6AddWatch(t, opts, state, dsn, step6PeerUnitID, step6PeerHCL(erya.fake.URL))

		srv := step6StartExecServer(t, opts, args)
		step6EnsureRoot(t, srv)
		step6WaitUnitLoaded(t, srv, step6PeerUnitID)
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, step6StaticUnitID+":evt-1")
		erya.addEvent("evt-both-1", step6StoryKey, "repost", "peer processes shared erya poll")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, step6StaticUnitID+":evt-both-1")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, step6PeerUnitID+":evt-both-1")

		status, body := step6Do(srv, http.MethodPost, "/api/v1/units/"+step6StaticUnitID+"/lifecycle", map[string]any{
			"action":          "resolve",
			"confirm_unit_id": step6StaticUnitID,
			"reason":          "retire static unit before restart",
		}, nil)
		if status != http.StatusOK || !bytes.Contains(body, []byte(`"status":"RESOLVED"`)) {
			t.Fatalf("resolve static status=%d body=%s", status, body)
		}
		srv.stop(t)

		rec, found := step6ReadUnitRecord(t, opts, dsn, step6StaticUnitID)
		if !found || rec.Status != store.UnitStatusResolved {
			t.Fatalf("persisted static unit = %+v found=%v, want RESOLVED", rec, found)
		}
		staticPostsBefore := erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-1")

		srv = step6StartExecServer(t, opts, args)
		step6EnsureRoot(t, srv)
		erya.addEvent("evt-2", step6StoryKey, "repost", "peer continues after resolved static restart")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, step6PeerUnitID+":evt-2")
		time.Sleep(100 * time.Millisecond)
		if got := erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-2"); got != 0 {
			t.Fatalf("resolved static collector restarted: %d posts", got)
		}
		if got := erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-1"); got != staticPostsBefore {
			t.Fatalf("resolved static collector reposted old event: %d -> %d", staticPostsBefore, got)
		}
		rec, found = step6ReadUnitRecord(t, opts, dsn, step6StaticUnitID)
		if !found || rec.Status != store.UnitStatusResolved {
			t.Fatalf("post-restart static unit = %+v found=%v, want RESOLVED", rec, found)
		}
		srv.stop(t)
	})

	t.Run("resolved_managed_watch", func(t *testing.T) {
		erya := &step6Erya{}
		erya.fake = newStep6EryaServer(t, erya)
		erya.addEvent("evt-1", step6StoryKey, "breakthrough", "EU approves EUV supply chain funding")
		opts := step6NewOptions(t)
		state := t.TempDir()
		dsn := filepath.Join(state, "nerv.db")
		args := step6ServerArgs(state, dsn, "")
		const resolvedID = "resolved-watch"
		const peerID = "peer-watch"
		step6AddWatch(t, opts, state, dsn, resolvedID, step6PeerHCL(erya.fake.URL))
		step6AddWatch(t, opts, state, dsn, peerID, step6PeerHCL(erya.fake.URL))
		if !step6WatchSourceExists(state, resolvedID) {
			t.Fatalf("managed watch HCL missing before start")
		}

		srv := step6StartExecServer(t, opts, args)
		step6EnsureRoot(t, srv)
		step6WaitUnitLoaded(t, srv, resolvedID)
		step6WaitUnitLoaded(t, srv, peerID)
		erya.addEvent("evt-both-1", step6StoryKey, "repost", "both managed watches process shared poll")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, resolvedID+":evt-both-1")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, peerID+":evt-both-1")

		status, body := step6Do(srv, http.MethodPost, "/api/v1/units/"+resolvedID+"/lifecycle", map[string]any{
			"action":          "resolve",
			"confirm_unit_id": resolvedID,
			"reason":          "retire managed watch while HCL remains",
		}, nil)
		if status != http.StatusOK || !bytes.Contains(body, []byte(`"status":"RESOLVED"`)) {
			t.Fatalf("resolve managed watch status=%d body=%s", status, body)
		}
		if !step6WatchSourceExists(state, resolvedID) {
			t.Fatalf("resolve must leave the managed watch HCL on disk")
		}
		srv.stop(t)

		rec, found := step6ReadUnitRecord(t, opts, dsn, resolvedID)
		if !found || rec.Status != store.UnitStatusResolved {
			t.Fatalf("persisted managed watch = %+v found=%v, want RESOLVED", rec, found)
		}

		srv = step6StartExecServer(t, opts, args)
		step6EnsureRoot(t, srv)
		erya.addEvent("evt-2", step6StoryKey, "repost", "peer watch continues after restart")
		step6WaitObservation(t, t.Context(), erya, step6StoryKey, peerID+":evt-2")
		time.Sleep(100 * time.Millisecond)
		if got := erya.observationPostCount(step6StoryKey, resolvedID+":evt-2"); got != 0 {
			t.Fatalf("resolved managed watch collector restarted: %d posts", got)
		}
		if !step6WatchSourceExists(state, resolvedID) {
			t.Fatalf("restart removed the resolved managed watch HCL")
		}
		rec, found = step6ReadUnitRecord(t, opts, dsn, resolvedID)
		if !found || rec.Status != store.UnitStatusResolved {
			t.Fatalf("post-restart managed watch = %+v found=%v, want RESOLVED", rec, found)
		}
		srv.stop(t)
	})
}

// TestStep6CLI_CoalescedSnapshotBaseline locks in QC-005: late subscribers,
// plan cutovers, and cold restarts with an existing physical cursor all receive
// a full state snapshot even when the upstream value is unchanged.
func TestStep6CLI_CoalescedSnapshotBaseline(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	for _, unitID := range []string{"unit-a", "unit-b", "unit-c"} {
		step6SeedUnit(t, st, unitID)
	}
	stack := step6NewCollectorStack(t, st)
	spec := step6TestSpec("github_pr_state", `{"repo":"org/repo"}`, spi.DeliveryStateSnapshot)

	var mu sync.Mutex
	collected := make(map[string][]protocol.EventEnvelope)
	sink := func(key string) spi.EventSink {
		return func(_ context.Context, ev protocol.EventEnvelope) error {
			mu.Lock()
			collected[key] = append(collected[key], ev)
			mu.Unlock()
			return nil
		}
	}

	specA := spec
	specA.ID = "unit-a:signal.pr"
	if err := stack.host.Start(ctx, specA, sink("a")); err != nil {
		t.Fatalf("start A: %v", err)
	}
	snapshot := step6SnapshotEvent("pr-42", "github_pr_state", "org/repo", 42)
	if !stack.fake.emit("github_pr_state", `"repo":"org/repo"`, snapshot) {
		t.Fatal("no physical sink for github_pr_state")
	}
	step6WaitCollected(t, ctx, &mu, collected, "a")

	specB := spec
	specB.ID = "unit-b:signal.pr"
	if err := stack.host.Start(ctx, specB, sink("b")); err != nil {
		t.Fatalf("start late B: %v", err)
	}
	step6WaitCollected(t, ctx, &mu, collected, "b")

	if err := stack.host.Stop(ctx, "unit-a:signal.pr"); err != nil {
		t.Fatalf("stop A: %v", err)
	}
	specA2 := spec
	specA2.ID = "unit-a:signal.pr#rev2"
	if err := stack.host.Start(ctx, specA2, sink("a-rev2")); err != nil {
		t.Fatalf("start cutover A: %v", err)
	}
	step6WaitCollected(t, ctx, &mu, collected, "a-rev2")

	physicalID := stack.fake.physicalID("github_pr_state", `"repo":"org/repo"`)
	if physicalID == "" {
		t.Fatal("missing physical sensor ID for snapshot feed")
	}
	if err := stack.cursors.SaveCursor(ctx, physicalID, "C1"); err != nil {
		t.Fatalf("save physical cursor: %v", err)
	}

	cold := step6NewCollectorStack(t, st)
	specC := spec
	specC.ID = "unit-c:signal.pr"
	if err := cold.host.Start(ctx, specC, sink("cold-c")); err != nil {
		t.Fatalf("start cold C: %v", err)
	}
	if cur, ok, err := st.LoadCursor(ctx, physicalID); err != nil || !ok || cur != "C1" {
		t.Fatalf("cold start physical cursor = %q ok=%v err=%v, want C1", cur, ok, err)
	}
	step6WaitCollected(t, ctx, &mu, collected, "cold-c")

	for _, key := range []string{"a", "b", "a-rev2", "cold-c"} {
		events := step6Collected(&mu, collected, key)
		if len(events) == 0 {
			t.Fatalf("subscriber %q received no snapshot", key)
		}
		last := events[len(events)-1]
		if !strings.HasSuffix(last.EventID, "pr-42") || last.ResourceKey != "org/repo" {
			t.Fatalf("subscriber %q snapshot = %+v, want PR #42", key, last)
		}
	}
}

// TestStep6CLI_SnapshotBaselineSubscriptionHandoff locks in QC-020: the
// queueing delivery is subscribed before the baseline is captured, so a
// revision published at the handoff boundary is queued and delivered even
// when the upstream goes idle immediately afterwards.
func TestStep6CLI_SnapshotBaselineSubscriptionHandoff(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	for _, unitID := range []string{"unit-a", "unit-b"} {
		step6SeedUnit(t, st, unitID)
	}
	stack := step6NewCollectorStack(t, st)
	spec := step6TestSpec("github_pr_state", `{"repo":"org/repo"}`, spi.DeliveryStateSnapshot)

	var mu sync.Mutex
	collected := make(map[string][]protocol.EventEnvelope)
	sink := func(key string) spi.EventSink {
		return func(_ context.Context, ev protocol.EventEnvelope) error {
			mu.Lock()
			collected[key] = append(collected[key], ev)
			mu.Unlock()
			return nil
		}
	}

	specA := spec
	specA.ID = "unit-a:signal.pr"
	if err := stack.host.Start(ctx, specA, sink("a")); err != nil {
		t.Fatalf("start A: %v", err)
	}
	rev1 := step6RawEvent("pr-42-rev1", "github_pr_state", "pr", "org/repo", `{"pr_number":42,"state":"open"}`)
	if !stack.fake.emit("github_pr_state", `"repo":"org/repo"`, rev1) {
		t.Fatal("no physical sink for github_pr_state")
	}
	step6WaitCollected(t, ctx, &mu, collected, "a")
	physicalID := stack.fake.physicalID("github_pr_state", `"repo":"org/repo"`)
	if physicalID == "" {
		t.Fatal("missing physical sensor ID")
	}
	if err := stack.cursors.SaveCursor(ctx, physicalID, "C1"); err != nil {
		t.Fatalf("save physical cursor C1: %v", err)
	}

	paused := make(chan struct{})
	release := make(chan struct{})
	var pauseOnce sync.Once
	stack.host.afterSnapshotBaseline = func(string) {
		pauseOnce.Do(func() {
			close(paused)
			<-release
		})
	}
	specB := spec
	specB.ID = "unit-b:signal.pr"
	startB := make(chan error, 1)
	go func() {
		startB <- stack.host.Start(ctx, specB, sink("b"))
	}()
	select {
	case <-paused:
	case <-time.After(3 * time.Second):
		t.Fatal("B did not reach baseline handoff boundary")
	}

	rev2 := step6RawEvent("pr-42-rev2", "github_pr_state", "pr", "org/repo", `{"pr_number":42,"state":"closed"}`)
	if !stack.fake.emit("github_pr_state", `"repo":"org/repo"`, rev2) {
		t.Fatal("no physical sink while B paused at handoff")
	}
	close(release)
	select {
	case err := <-startB:
		if err != nil {
			t.Fatalf("start B: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("B did not finish handoff")
	}

	step6Until(t, ctx, 3*time.Second, "B receives revision published at handoff", func() bool {
		events := step6Collected(&mu, collected, "b")
		return len(events) > 0 && strings.HasSuffix(events[len(events)-1].EventID, "pr-42-rev2")
	})
	if events := step6Collected(&mu, collected, "b"); len(events) != 2 || !strings.HasSuffix(events[0].EventID, "pr-42-rev1") || !strings.HasSuffix(events[1].EventID, "pr-42-rev2") {
		t.Fatalf("B snapshots = %+v, want rev1 then rev2", events)
	}
	if cur, found, err := st.LoadCursor(ctx, physicalID); err != nil || !found || cur != "C1" {
		t.Fatalf("physical cursor after handoff = %q found=%v err=%v, want C1 (no rewind)", cur, found, err)
	}
}

// TestStep6CLI_SharedSubscriptionFence locks in QC-006: a fan-out callback
// already captured for a sleeping subscriber is fenced at dispatch without
// stopping peers; waking installs a fresh subscription that receives new events.
func TestStep6CLI_SharedSubscriptionFence(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	step6SeedUnit(t, st, "unit-a")
	step6SeedUnit(t, st, "unit-b")
	stack := step6NewCollectorStack(t, st)
	spec := step6TestSpec("erya_context_linked", `{"feed":"fence"}`, spi.DeliveryEvent)

	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	var aOnce sync.Once
	var aCount, bCount atomic.Int32
	specA := spec
	specA.ID = "unit-a:signal.links"
	if err := stack.host.Start(ctx, specA, func(_ context.Context, ev protocol.EventEnvelope) error {
		aCount.Add(1)
		if strings.HasSuffix(ev.EventID, "fence-1") {
			aOnce.Do(func() { close(aEntered) })
			<-aRelease
		}
		return nil
	}); err != nil {
		t.Fatalf("start A: %v", err)
	}
	specB := spec
	specB.ID = "unit-b:signal.links"
	if err := stack.host.Start(ctx, specB, func(_ context.Context, _ protocol.EventEnvelope) error {
		bCount.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("start B: %v", err)
	}
	for _, collectorID := range []string{specA.ID, specB.ID} {
		step6Until(t, ctx, 3*time.Second, "subscription join complete "+collectorID, func() bool {
			stack.host.mu.Lock()
			delivery := stack.host.deliveries[collectorID]
			stack.host.mu.Unlock()
			if delivery == nil {
				return false
			}
			delivery.mu.Lock()
			defer delivery.mu.Unlock()
			return !delivery.joining
		})
	}

	fanOutDone := make(chan struct{})
	go func() {
		defer close(fanOutDone)
		stack.fake.emit("erya_context_linked", `"feed":"fence"`,
			step6RawEvent("fence-1", "erya_context_linked", "links", "story-key", `{}`))
	}()
	select {
	case <-aEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("A never observed the shared fan-out")
	}

	// Sleep B while the shared fan-out has already captured both callbacks.
	if err := stack.host.Stop(ctx, "unit-b:signal.links"); err != nil {
		t.Fatalf("stop B: %v", err)
	}
	close(aRelease)
	select {
	case <-fanOutDone:
	case <-time.After(3 * time.Second):
		t.Fatal("fan-out did not finish after releasing A")
	}
	if got := bCount.Load(); got != 0 {
		t.Fatalf("stopped B received %d fenced deliveries, want 0", got)
	}
	if got := aCount.Load(); got != 1 {
		t.Fatalf("A deliveries = %d, want 1", got)
	}

	// Explicit wake installs a fresh B subscription; only that subscription
	// receives the next event while A stays live.
	var b2Mu sync.Mutex
	var b2Events []string
	specB2 := spec
	specB2.ID = "unit-b:signal.links#rev2"
	if err := stack.host.Start(ctx, specB2, func(_ context.Context, ev protocol.EventEnvelope) error {
		b2Mu.Lock()
		b2Events = append(b2Events, ev.EventID)
		b2Mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("wake B subscription: %v", err)
	}
	if !stack.fake.emit("erya_context_linked", `"feed":"fence"`,
		step6RawEvent("fence-2", "erya_context_linked", "links", "story-key", `{}`)) {
		t.Fatal("shared sensor stopped after B slept")
	}
	step6Until(t, ctx, 3*time.Second, "new B subscription receives next event", func() bool {
		b2Mu.Lock()
		defer b2Mu.Unlock()
		return len(b2Events) == 1
	})
	time.Sleep(80 * time.Millisecond)
	b2Mu.Lock()
	gotB2 := append([]string(nil), b2Events...)
	b2Mu.Unlock()
	if len(gotB2) != 1 || !strings.HasSuffix(gotB2[0], "fence-2") {
		t.Fatalf("new B subscription events = %v, want only fence-2", gotB2)
	}
	if got := bCount.Load(); got != 0 {
		t.Fatalf("stopped B callback received a later event: %d", got)
	}
	if got := aCount.Load(); got != 2 {
		t.Fatalf("A deliveries = %d, want 2 (peer stays live)", got)
	}
}

// TestStep6CLI_CursorJoinSerialization locks in QC-007: concurrent join/copy
// and physical checkpoint publication cannot regress a cursor, and a failed
// alias write is retried instead of leaving the logical cursor stale.
func TestStep6CLI_CursorJoinSerialization(t *testing.T) {
	t.Run("join_cannot_overwrite_committed_checkpoint", func(t *testing.T) {
		ctx := t.Context()
		base := store.NewMemStore()
		const physicalID = "vs:overlap"
		const logicalID = "unit:signal.links"
		spec := step6TestSpec("erya_context_linked", `{"feed":"overlap"}`, spi.DeliveryEvent)
		sensorKey := coalescedSensorKey(spec)
		if err := base.SaveCursor(ctx, physicalID, "C1"); err != nil {
			t.Fatal(err)
		}

		readC1 := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		hooked := &step6CursorHookStore{
			Store: base,
			onLoad: func(id string) {
				if id != physicalID {
					return
				}
				once.Do(func() {
					close(readC1)
					<-release
				})
			},
		}
		mirror := newSensorCursorMirror(hooked)
		mirror.mu.Lock()
		mirror.physicalBySensor[sensorKey] = physicalID
		mirror.mu.Unlock()
		mirror.attachLogical(sensorKey, logicalID)

		joinDone := make(chan struct{})
		go func() {
			defer close(joinDone)
			mirror.syncLogical(ctx, sensorKey, logicalID)
		}()
		select {
		case <-readC1:
		case <-time.After(3 * time.Second):
			t.Fatal("join never read the physical cursor")
		}

		saveDone := make(chan error, 1)
		go func() { saveDone <- mirror.SaveCursor(ctx, physicalID, "C2") }()
		select {
		case err := <-saveDone:
			t.Fatalf("SaveCursor committed while join held the sensor lock: %v", err)
		case <-time.After(80 * time.Millisecond):
		}
		close(release)
		select {
		case <-joinDone:
		case <-time.After(3 * time.Second):
			t.Fatal("join did not finish")
		}
		select {
		case err := <-saveDone:
			if err != nil {
				t.Fatalf("SaveCursor: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("SaveCursor did not resume after join")
		}

		physical, ok, err := base.LoadCursor(ctx, physicalID)
		if err != nil || !ok || physical != "C2" {
			t.Fatalf("physical cursor = %q ok=%v err=%v, want C2", physical, ok, err)
		}
		logical, ok, err := base.LoadCursor(ctx, logicalID)
		if err != nil || !ok || logical != "C2" {
			t.Fatalf("logical cursor = %q ok=%v err=%v, want C2", logical, ok, err)
		}
		mirror.mu.RLock()
		pending := len(mirror.pendingAliases)
		mirror.mu.RUnlock()
		if pending != 0 {
			t.Fatalf("pending aliases = %d, want 0", pending)
		}
	})

	t.Run("alias_write_failure_is_retried", func(t *testing.T) {
		ctx := t.Context()
		base := store.NewMemStore()
		const physicalID = "vs:alias"
		const logicalID = "unit:signal.links"
		spec := step6TestSpec("erya_context_linked", `{"feed":"alias"}`, spi.DeliveryEvent)
		sensorKey := coalescedSensorKey(spec)
		if err := base.SaveCursor(ctx, physicalID, "C1"); err != nil {
			t.Fatal(err)
		}
		if err := base.SaveCursor(ctx, logicalID, "C1"); err != nil {
			t.Fatal(err)
		}
		hooked := &step6CursorHookStore{
			Store:        base,
			failSaveOnce: map[string]bool{logicalID: true},
		}
		mirror := newSensorCursorMirror(hooked)
		mirror.mu.Lock()
		mirror.physicalBySensor[sensorKey] = physicalID
		mirror.mu.Unlock()
		mirror.attachLogical(sensorKey, logicalID)

		if err := mirror.SaveCursor(ctx, physicalID, "C2"); err != nil {
			t.Fatalf("SaveCursor physical C2: %v", err)
		}
		if physical, _, _ := base.LoadCursor(ctx, physicalID); physical != "C2" {
			t.Fatalf("physical cursor = %q, want C2", physical)
		}
		if logical, _, _ := base.LoadCursor(ctx, logicalID); logical != "C1" {
			t.Fatalf("logical cursor before retry = %q, want stale C1 (failure injected)", logical)
		}

		recovered, ok, err := mirror.LoadCursor(ctx, logicalID)
		if err != nil || !ok || recovered != "C2" {
			t.Fatalf("recovered logical cursor = %q ok=%v err=%v, want C2", recovered, ok, err)
		}
		if stored, _, _ := base.LoadCursor(ctx, logicalID); stored != "C2" {
			t.Fatalf("stored logical cursor after retry = %q, want C2", stored)
		}
	})

	t.Run("stale_pending_alias_cannot_rewind_newer_checkpoint", func(t *testing.T) {
		ctx := t.Context()
		base := store.NewMemStore()
		const physicalID = "vs:stale-alias"
		const logicalID = "unit:signal.links"
		spec := step6TestSpec("erya_context_linked", `{"feed":"stale-alias"}`, spi.DeliveryEvent)
		sensorKey := coalescedSensorKey(spec)
		if err := base.SaveCursor(ctx, physicalID, "C0"); err != nil {
			t.Fatal(err)
		}
		if err := base.SaveCursor(ctx, logicalID, "C0"); err != nil {
			t.Fatal(err)
		}
		hooked := &step6CursorHookStore{
			Store:         base,
			failSaveCount: map[string]int{logicalID + "\x00C1": 2},
		}
		mirror := newSensorCursorMirror(hooked)
		mirror.mu.Lock()
		mirror.physicalBySensor[sensorKey] = physicalID
		mirror.mu.Unlock()
		mirror.attachLogical(sensorKey, logicalID)

		if err := mirror.SaveCursor(ctx, physicalID, "C1"); err != nil {
			t.Fatalf("SaveCursor physical C1: %v", err)
		}
		if got, _, _ := base.LoadCursor(ctx, logicalID); got != "C0" {
			t.Fatalf("logical cursor after failed C1 mirror = %q, want C0", got)
		}
		mirror.mu.RLock()
		queuedC1 := mirror.pendingAliases[logicalID]
		mirror.mu.RUnlock()
		if queuedC1 != "C1" {
			t.Fatalf("pending alias after failed C1 mirror = %q, want C1", queuedC1)
		}
		if err := mirror.SaveCursor(ctx, physicalID, "C2"); err != nil {
			t.Fatalf("SaveCursor physical C2: %v", err)
		}
		if got, _, _ := base.LoadCursor(ctx, logicalID); got != "C2" {
			t.Fatalf("logical cursor after direct C2 write = %q, want C2", got)
		}
		if got, _, err := mirror.LoadCursor(ctx, physicalID); err != nil || got != "C2" {
			t.Fatalf("quiet physical LoadCursor = %q err=%v, want C2", got, err)
		}
		if got, _, err := mirror.LoadCursor(ctx, logicalID); err != nil || got != "C2" {
			t.Fatalf("quiet logical LoadCursor = %q err=%v, want C2", got, err)
		}
		physical, ok, err := base.LoadCursor(ctx, physicalID)
		if err != nil || !ok || physical != "C2" {
			t.Fatalf("base physical cursor = %q ok=%v err=%v, want C2", physical, ok, err)
		}
		logical, ok, err := base.LoadCursor(ctx, logicalID)
		if err != nil || !ok || logical != "C2" {
			t.Fatalf("base logical cursor = %q ok=%v err=%v, want C2", logical, ok, err)
		}
		mirror.mu.RLock()
		pending := len(mirror.pendingAliases)
		mirror.mu.RUnlock()
		if pending != 0 {
			t.Fatalf("pending aliases = %d, want 0", pending)
		}
	})
}

// TestStep6CLI_CutoverReplayAnchorsPerSignal locks in QC-008: a cutover's
// catch-up position is per logical signal, so starting replacement A first
// cannot consume feed B's handoff.
func TestStep6CLI_CutoverReplayAnchorsPerSignal(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	for _, unitID := range []string{"u", "peer-a", "peer-b"} {
		step6SeedUnit(t, st, unitID)
	}
	stack := step6NewCollectorStack(t, st)
	specA := step6TestSpec("erya_context_linked", `{"feed":"a"}`, spi.DeliveryEvent)
	specB := step6TestSpec("erya_context_linked", `{"feed":"b"}`, spi.DeliveryEvent)

	var mu sync.Mutex
	collected := make(map[string][]protocol.EventEnvelope)
	sink := func(key string) spi.EventSink {
		return func(_ context.Context, ev protocol.EventEnvelope) error {
			mu.Lock()
			collected[key] = append(collected[key], ev)
			mu.Unlock()
			return nil
		}
	}
	start := func(unitID, addr string, spec spi.CollectorSpec, key string) {
		t.Helper()
		s := spec
		s.ID = unitID + ":signal." + addr
		if err := stack.host.Start(ctx, s, sink(key)); err != nil {
			t.Fatalf("start %s: %v", key, err)
		}
	}
	start("u", "a", specA, "u-a")
	start("u", "b", specB, "u-b")
	start("peer-a", "a", specA, "peer-a")
	start("peer-b", "b", specB, "peer-b")
	time.Sleep(30 * time.Millisecond)

	if err := stack.host.Stop(ctx, "u:signal.b"); err != nil {
		t.Fatalf("stop u:b: %v", err)
	}
	if err := stack.host.Stop(ctx, "u:signal.a"); err != nil {
		t.Fatalf("stop u:a: %v", err)
	}
	time.Sleep(10 * time.Millisecond)

	bEvent := step6RawEvent("cutover-b1", "erya_context_linked", "links", "story-key", `{}`)
	if !stack.fake.emit("erya_context_linked", `"feed":"b"`, bEvent) {
		t.Fatal("feed B physical stream stopped despite peer subscription")
	}
	step6Until(t, ctx, 3*time.Second, "peer-b consumes feed B event", func() bool {
		return len(step6Collected(&mu, collected, "peer-b")) == 1
	})

	// Start replacement A first; it must only consume feed A's replay anchor.
	specA2 := specA
	specA2.ID = "u:signal.a#rev2"
	if err := stack.host.Start(ctx, specA2, sink("u-rev2-a")); err != nil {
		t.Fatalf("start replacement A: %v", err)
	}
	specB2 := specB
	specB2.ID = "u:signal.b#rev2"
	if err := stack.host.Start(ctx, specB2, sink("u-rev2-b")); err != nil {
		t.Fatalf("start replacement B: %v", err)
	}

	step6Until(t, ctx, 3*time.Second, "replacement B consumes the handoff event", func() bool {
		return len(step6Collected(&mu, collected, "u-rev2-b")) == 1
	})
	time.Sleep(80 * time.Millisecond)
	if got := step6Collected(&mu, collected, "u-rev2-b"); len(got) != 1 || !strings.HasSuffix(got[0].EventID, "cutover-b1") {
		t.Fatalf("replacement B events = %+v, want exactly one cutover-b1", got)
	}
	if got := step6Collected(&mu, collected, "u-rev2-a"); len(got) != 0 {
		t.Fatalf("replacement A received feed B event: %+v", got)
	}
	if got := step6Collected(&mu, collected, "peer-b"); len(got) != 1 {
		t.Fatalf("peer B events = %+v, want exactly one", got)
	}
	if got := step6Collected(&mu, collected, "peer-a"); len(got) != 0 {
		t.Fatalf("peer A events = %+v, want none", got)
	}
}

// TestStep6CLI_ReplayRetriesTransientSinkFailure locks in QC-013: a joining
// subscriber whose first catch-up delivery fails transiently receives the event
// exactly once, without rewinding the upstream cursor or duplicating A.
func TestStep6CLI_ReplayRetriesTransientSinkFailure(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	step6SeedUnit(t, st, "unit-a")
	step6SeedUnit(t, st, "unit-b")
	stack := step6NewCollectorStack(t, st)
	spec := step6TestSpec("erya_context_linked", `{"feed":"replay"}`, spi.DeliveryEvent)

	var aMu sync.Mutex
	var aEvents []protocol.EventEnvelope
	specA := spec
	specA.ID = "unit-a:signal.links"
	if err := stack.host.Start(ctx, specA, func(_ context.Context, ev protocol.EventEnvelope) error {
		aMu.Lock()
		aEvents = append(aEvents, ev)
		aMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("start A: %v", err)
	}

	event := step6RawEvent("join-evt-1", "erya_context_linked", "links", "story-key", `{"headline":"joined"}`)
	if !stack.fake.emit("erya_context_linked", `"feed":"replay"`, event) {
		t.Fatal("no physical sink for replay feed")
	}
	step6Until(t, ctx, 3*time.Second, "A records incremental event", func() bool {
		aMu.Lock()
		defer aMu.Unlock()
		return len(aEvents) == 1
	})
	physicalID := stack.fake.physicalID("erya_context_linked", `"feed":"replay"`)
	if physicalID == "" {
		t.Fatal("missing physical sensor ID")
	}
	if err := stack.cursors.SaveCursor(ctx, physicalID, "C2"); err != nil {
		t.Fatalf("save physical cursor C2: %v", err)
	}

	var bAttempts atomic.Int32
	var failFirst atomic.Bool
	failFirst.Store(true)
	var bMu sync.Mutex
	var bEvents []protocol.EventEnvelope
	specB := spec
	specB.ID = "unit-b:signal.links"
	if err := stack.host.Start(ctx, specB, func(_ context.Context, ev protocol.EventEnvelope) error {
		bAttempts.Add(1)
		if failFirst.CompareAndSwap(true, false) {
			return errors.New("injected transient sink failure")
		}
		bMu.Lock()
		bEvents = append(bEvents, ev)
		bMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("start joining B: %v", err)
	}

	step6Until(t, ctx, 5*time.Second, "B replay succeeds after transient failure", func() bool {
		bMu.Lock()
		defer bMu.Unlock()
		return len(bEvents) == 1
	})
	if got := bAttempts.Load(); got < 2 {
		t.Fatalf("B sink attempts = %d, want >= 2 after one transient failure", got)
	}
	step6Until(t, ctx, 3*time.Second, "B publishes acknowledged logical cursor", func() bool {
		cur, ok, err := st.LoadCursor(ctx, "unit-b:signal.links")
		return err == nil && ok && cur == "C2"
	})
	if cur, ok, err := st.LoadCursor(ctx, physicalID); err != nil || !ok || cur != "C2" {
		t.Fatalf("physical cursor after replay = %q ok=%v err=%v, want C2 (no rewind)", cur, ok, err)
	}
	if cur, ok, err := st.LoadCursor(ctx, "unit-b:signal.links"); err != nil || !ok || cur != "C2" {
		t.Fatalf("logical cursor after replay = %q ok=%v err=%v, want C2", cur, ok, err)
	}

	// Re-emitting the same event through the live fan-out must not duplicate
	// side effects for either subscriber.
	if !stack.fake.emit("erya_context_linked", `"feed":"replay"`, event) {
		t.Fatal("no physical sink after replay")
	}
	time.Sleep(80 * time.Millisecond)
	bMu.Lock()
	gotB := len(bEvents)
	bMu.Unlock()
	aMu.Lock()
	gotA := len(aEvents)
	aMu.Unlock()
	if gotA != 1 || gotB != 1 {
		t.Fatalf("duplicate delivery after replay: A=%d B=%d, want 1/1", gotA, gotB)
	}
}

// TestStep6CLI_CatchupPendingSurvivesRestart locks in QC-013: catch-up events
// for a joining subscriber are persisted with their checkpoint, the logical
// cursor is published only after sink acknowledgment, and a restart recovers
// the event exactly once without rewinding or repeating peer A.
func TestStep6CLI_CatchupPendingSurvivesRestart(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "step6-catchup.db")
	st, err := local.OpenSQLiteStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open SQLite store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	step6SeedUnit(t, st, "unit-a")
	step6SeedUnit(t, st, "unit-b")
	spec := step6TestSpec("erya_context_linked", `{"feed":"durable-replay"}`, spi.DeliveryEvent)

	first := step6NewCollectorStack(t, st)
	var aMu sync.Mutex
	var aEvents []protocol.EventEnvelope
	specA := spec
	specA.ID = "unit-a:signal.links"
	if err := first.host.Start(ctx, specA, func(_ context.Context, ev protocol.EventEnvelope) error {
		aMu.Lock()
		aEvents = append(aEvents, ev)
		aMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("start A: %v", err)
	}

	event := step6RawEvent("durable-join-1", "erya_context_linked", "links", "story-key", `{"headline":"durable"}`)
	if !first.fake.emit("erya_context_linked", `"feed":"durable-replay"`, event) {
		t.Fatal("no physical sink for durable replay feed")
	}
	step6Until(t, ctx, 3*time.Second, "A records incremental event", func() bool {
		aMu.Lock()
		defer aMu.Unlock()
		return len(aEvents) == 1
	})
	physicalID := first.fake.physicalID("erya_context_linked", `"feed":"durable-replay"`)
	if physicalID == "" {
		t.Fatal("missing physical sensor ID")
	}
	if err := first.cursors.SaveCursor(ctx, physicalID, "C2"); err != nil {
		t.Fatalf("save physical cursor C2: %v", err)
	}
	if cur, found, err := st.LoadCursor(ctx, specA.ID); err != nil || !found || cur != "C2" {
		t.Fatalf("A logical cursor before B join = %q found=%v err=%v, want C2", cur, found, err)
	}

	attempted := make(chan struct{})
	var failedOnce sync.Once
	specB := spec
	specB.ID = "unit-b:signal.links"
	if err := first.cursors.SaveCursor(ctx, specB.ID, "C1"); err != nil {
		t.Fatalf("seed B logical cursor C1: %v", err)
	}
	if err := first.host.Start(ctx, specB, func(sinkCtx context.Context, _ protocol.EventEnvelope) error {
		failed := false
		failedOnce.Do(func() {
			failed = true
			close(attempted)
		})
		if failed {
			return errors.New("injected transient catch-up sink failure")
		}
		<-sinkCtx.Done()
		return sinkCtx.Err()
	}); err != nil {
		t.Fatalf("start B: %v", err)
	}
	select {
	case <-attempted:
	case <-time.After(3 * time.Second):
		t.Fatal("B never attempted catch-up delivery")
	}
	if err := first.host.Stop(ctx, specB.ID); err != nil {
		t.Fatalf("stop B before acknowledgment: %v", err)
	}

	if cur, found, err := st.LoadCursor(ctx, specB.ID); err != nil || !found || cur != "C1" {
		t.Fatalf("B logical cursor after stop = %q found=%v err=%v, want C1", cur, found, err)
	}
	pending, ok, err := first.host.loadPendingCatchup(ctx, specB.ID)
	if err != nil || !ok || len(pending.Events) == 0 {
		t.Fatalf("pending catch-up after stop = %+v ok=%v err=%v, want durable event", pending, ok, err)
	}
	if pending.TargetCursor != "C2" {
		t.Fatalf("pending catch-up target cursor = %q, want C2", pending.TargetCursor)
	}
	if pending.Events[0].EventID != event.EventID {
		t.Fatalf("pending catch-up event = %q, want %q", pending.Events[0].EventID, event.EventID)
	}
	aMu.Lock()
	gotFirstA := len(aEvents)
	aMu.Unlock()
	if gotFirstA != 1 {
		t.Fatalf("A events before restart = %d, want 1", gotFirstA)
	}
	if err := first.coalescer.Close(ctx); err != nil {
		t.Fatalf("close first collector process: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close SQLite store before restart: %v", err)
	}

	reopened, err := local.OpenSQLiteStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen SQLite store: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if cur, found, err := reopened.LoadCursor(ctx, specB.ID); err != nil || !found || cur != "C1" {
		t.Fatalf("B logical cursor after process restart = %q found=%v err=%v, want C1", cur, found, err)
	}

	second := step6NewCollectorStack(t, reopened)
	if durable, ok, err := second.host.loadPendingCatchup(ctx, specB.ID); err != nil || !ok || len(durable.Events) != 1 {
		t.Fatalf("pending catch-up after process restart = %+v ok=%v err=%v, want one durable event", durable, ok, err)
	} else if durable.TargetCursor != "C2" || durable.Events[0].EventID != event.EventID {
		t.Fatalf("pending catch-up after process restart = %+v, want target C2 event %q", durable, event.EventID)
	}
	var a2Mu sync.Mutex
	var a2Events []protocol.EventEnvelope
	if err := second.host.Start(ctx, specA, func(_ context.Context, ev protocol.EventEnvelope) error {
		a2Mu.Lock()
		a2Events = append(a2Events, ev)
		a2Mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("restart A: %v", err)
	}
	var bMu sync.Mutex
	var bEvents []protocol.EventEnvelope
	if err := second.host.Start(ctx, specB, func(_ context.Context, ev protocol.EventEnvelope) error {
		bMu.Lock()
		bEvents = append(bEvents, ev)
		bMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("restart B: %v", err)
	}

	step6Until(t, ctx, 3*time.Second, "B recovers pending event after restart", func() bool {
		bMu.Lock()
		defer bMu.Unlock()
		return len(bEvents) == 1
	})
	step6Until(t, ctx, 3*time.Second, "B publishes acknowledged logical cursor", func() bool {
		cur, found, err := reopened.LoadCursor(ctx, specB.ID)
		return err == nil && found && cur == "C2"
	})
	step6Until(t, ctx, 3*time.Second, "pending catch-up record retired", func() bool {
		_, found, err := second.host.loadPendingCatchup(ctx, specB.ID)
		return err == nil && !found
	})
	time.Sleep(80 * time.Millisecond)

	bMu.Lock()
	gotB := append([]protocol.EventEnvelope(nil), bEvents...)
	bMu.Unlock()
	a2Mu.Lock()
	gotA := len(a2Events)
	a2Mu.Unlock()
	if len(gotB) != 1 || !strings.HasSuffix(gotB[0].EventID, "durable-join-1") {
		t.Fatalf("B recovered events = %+v, want exactly one durable-join-1", gotB)
	}
	if gotA != 0 {
		t.Fatalf("A repeated events after restart = %d, want 0", gotA)
	}
	if cur, found, err := reopened.LoadCursor(ctx, physicalID); err != nil || !found || cur != "C2" {
		t.Fatalf("physical cursor after restart = %q found=%v err=%v, want C2", cur, found, err)
	}
	if cur, found, err := reopened.LoadCursor(ctx, specB.ID); err != nil || !found || cur != "C2" {
		t.Fatalf("B logical cursor after restart = %q found=%v err=%v, want C2", cur, found, err)
	}
	if cur, found, err := reopened.LoadCursor(ctx, specA.ID); err != nil || !found || cur != "C2" {
		t.Fatalf("A logical cursor after restart = %q found=%v err=%v, want C2 (no rewind)", cur, found, err)
	}
}

// TestStep6CLI_StopAnchorRetention locks in QC-019's bounded ledger: retired
// collector catch-up entries cannot grow without bound and expire by retention.
func TestStep6CLI_StopAnchorRetention(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	stack := step6NewCollectorStack(t, st)
	now := time.Now().UTC()
	stack.host.mu.Lock()
	stack.host.lastStop = make(map[string]time.Time)
	for i := 0; i < maxStopAnchors+32; i++ {
		stack.host.lastStop[fmt.Sprintf("retired-%d:addr", i)] = now.Add(-time.Duration(i) * time.Second)
	}
	stack.host.pruneStopAnchorsLocked(now)
	if got := len(stack.host.lastStop); got != maxStopAnchors {
		stack.host.mu.Unlock()
		t.Fatalf("stop anchors = %d, want bounded %d", got, maxStopAnchors)
	}
	stack.host.mu.Unlock()

	later := now.Add(stopAnchorRetention + time.Minute)
	stack.host.mu.Lock()
	stack.host.pruneStopAnchorsLocked(later)
	got := len(stack.host.lastStop)
	stack.host.mu.Unlock()
	if got != 0 {
		t.Fatalf("expired stop anchors = %d, want 0", got)
	}
	_ = ctx
}

func step6AssertSingleBinary(t *testing.T) {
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

func step6AssertCLIServerWiring(t *testing.T) {
	t.Helper()
	opts := step6NewOptions(t)
	state := t.TempDir()
	srv := step6StartExecServer(t, opts, step6ServerArgs(state, filepath.Join(state, "nerv.db"), ""))
	resp, err := srv.client.Get(srv.base + "/api/v1/whoami")
	if err != nil {
		t.Fatalf("whoami request: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("whoami status = %d, want 200", resp.StatusCode)
	}
	srv.stop(t)
}

// ---------------------------------------------------------------------------
// Real Execute server fixture
// ---------------------------------------------------------------------------

type step6Scenario struct {
	t         *testing.T
	erya      *step6Erya
	r42       *step6R42
	opts      Options
	state     string
	configDir string
	dsn       string
	args      []string
	server    *step6ExecServer
}

func step6NewScenario(t *testing.T) *step6Scenario {
	t.Helper()
	erya := &step6Erya{}
	erya.fake = newStep6EryaServer(t, erya)
	erya.addEvent("evt-1", step6StoryKey, "breakthrough", "EU approves EUV supply chain funding")
	erya.stageEvent("evt-2", step6StoryKey, "repost", "EU ministers meet on EUV tooling")
	erya.stageEvent("evt-3", step6StoryKey, "retraction", "Correction: EUV funding report retracted")
	erya.stageEvent("evt-4", step6StoryKey, "repost", "Wire repost: EUV funding report")

	r42 := &step6R42{}
	r42.fake = newStep6R42Server(t, r42)

	opts := step6NewOptions(t)
	state := t.TempDir()
	configDir := filepath.Join(state, "config")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal(err)
	}
	staticHCL := step6StaticUnitHCL(erya.fake.URL, r42.fake.URL, "http://127.0.0.1:7878")
	if err := os.WriteFile(filepath.Join(configDir, "static.nerv.hcl"), []byte(staticHCL), 0o600); err != nil {
		t.Fatal(err)
	}
	dsn := filepath.Join(state, "nerv.db")
	s := &step6Scenario{
		t:         t,
		erya:      erya,
		r42:       r42,
		opts:      opts,
		state:     state,
		configDir: configDir,
		dsn:       dsn,
		args:      step6ServerArgs(state, dsn, configDir),
	}
	s.server = step6StartExecServer(t, opts, s.args)
	step6EnsureRoot(t, s.server)
	return s
}

func step6NewOptions(t *testing.T) Options {
	t.Helper()
	providers := DefaultProviderRegistry()
	if err := providers.Register(&step6WildProvider{}); err != nil {
		t.Fatalf("register wildprobe provider: %v", err)
	}
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{
		"erya": "fixture-erya-token",
		"r42":  "fixture-r42-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	transport := &step6LoopbackTransport{base: &http.Transport{Proxy: nil}}
	t.Cleanup(transport.CloseIdleConnections)
	return Options{
		Secrets:   secrets,
		Providers: providers,
		HTTPClient: &http.Client{
			Transport:     transport,
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func step6ServerArgs(state, dsn, configDir string) []string {
	args := []string{
		"server", "--dev", "--listen", "127.0.0.1:0",
		"--state-dir=" + state,
		"--db-driver=sqlite",
		"--dsn=" + dsn,
		"--watch-sync-interval=20ms",
		"--reminder-interval=20ms",
	}
	if configDir != "" {
		args = append(args, "--config-dir="+configDir)
	}
	return args
}

func (s *step6Scenario) addWatch(t *testing.T, unitID, source string) {
	t.Helper()
	step6AddWatch(t, s.opts, s.state, s.dsn, unitID, source)
}

func step6AddWatch(t *testing.T, opts Options, state, dsn, unitID, source string) {
	t.Helper()
	srcPath := filepath.Join(t.TempDir(), unitID+".nerv.hcl")
	if err := os.WriteFile(srcPath, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := Execute(t.Context(), []string{
		"watch", "add", srcPath,
		"--id=" + unitID,
		"--state-dir=" + state,
		"--db-driver=sqlite",
		"--dsn=" + dsn,
		"--json",
	}, &stdout, &stderr, opts)
	if code != ExitOK {
		t.Fatalf("watch add %s exit=%d stderr=%s stdout=%s", unitID, code, stderr.String(), stdout.String())
	}
}

func step6WatchSourceExists(state, unitID string) bool {
	root := filepath.Join(state, "watches", "active")
	found := false
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry == nil || entry.IsDir() {
			return nil
		}
		if entry.Name() == unitID+".nerv.hcl" {
			found = true
		}
		return nil
	})
	return found
}

func step6StartExecServer(t *testing.T, opts Options, args []string) *step6ExecServer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	out := make(chan string, 16)
	stderr := &step6SyncBuffer{}
	done := make(chan int, 1)
	argsCopy := append([]string(nil), args...)
	go func() {
		done <- Execute(ctx, argsCopy, step6ChannelWriter{out: out}, stderr, opts)
	}()

	var base string
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for base == "" {
		select {
		case line := <-out:
			if strings.HasPrefix(line, "listening on ") {
				base = strings.TrimSpace(strings.TrimPrefix(line, "listening on "))
			}
		case code := <-done:
			cancel()
			t.Fatalf("nerv server exited early with code %d: %s", code, stderr.String())
		case <-deadline.C:
			cancel()
			t.Fatalf("timed out waiting for nerv server readiness: %s", stderr.String())
		}
	}
	srv := &step6ExecServer{
		base:   base,
		client: &http.Client{Timeout: 3 * time.Second},
		ctx:    ctx,
		cancel: cancel,
		done:   done,
		stderr: stderr,
	}
	t.Cleanup(func() { srv.stop(t) })
	return srv
}

type step6ExecServer struct {
	base   string
	client *http.Client
	ctx    context.Context
	cancel context.CancelFunc
	done   chan int
	stderr *step6SyncBuffer
	mu     sync.Mutex
	closed bool
}

func (s *step6ExecServer) stop(t *testing.T) {
	t.Helper()
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	select {
	case code := <-s.done:
		if code != ExitOK {
			t.Fatalf("nerv server exit code = %d, want %d: %s", code, ExitOK, s.stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("nerv server did not shut down after cancel: %s", s.stderr.String())
	}
}

func step6Do(srv *step6ExecServer, method, path string, body any, headers map[string]string) (int, []byte) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, []byte(err.Error())
		}
		reader = bytes.NewReader(raw)
	}
	ctx := context.Background()
	if srv != nil && srv.ctx != nil {
		ctx = srv.ctx
	}
	req, err := http.NewRequestWithContext(ctx, method, srv.base+path, reader)
	if err != nil {
		return 0, []byte(err.Error())
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := srv.client.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func step6EnsureRoot(t *testing.T, srv *step6ExecServer) {
	t.Helper()
	status, body := step6Do(srv, http.MethodPatch, "/api/v1/directories/settings?path=%2F", map[string]any{"visibility": "public"}, nil)
	if status != http.StatusOK {
		t.Fatalf("root visibility status=%d body=%s", status, body)
	}
}

// ---------------------------------------------------------------------------
// Probe assertions
// ---------------------------------------------------------------------------

func (s *step6Scenario) runProbe2(t *testing.T) {
	t.Helper()
	step6Until(t, t.Context(), 12*time.Second, "first breakthrough alone starts research", func() bool {
		return s.r42.count() == 1
	})
	evt1Poll := s.erya.deliveryPoll("evt-1")
	if evt1Poll <= 0 {
		t.Fatalf("evt-1 was not delivered by a real erya poll")
	}
	if poll := s.erya.deliveryPoll("evt-3"); poll != 0 {
		t.Fatalf("staged retraction was served before release on poll %d", poll)
	}

	if !s.erya.releaseEvent("evt-2") {
		t.Fatal("evt-2 was not staged")
	}
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-2", 6*time.Second)

	if !s.erya.releaseEvent("evt-3") {
		t.Fatal("evt-3 was not staged")
	}
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-3", 6*time.Second)

	if !s.erya.releaseEvent("evt-4") {
		t.Fatal("evt-4 was not staged")
	}
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-4", 6*time.Second)

	p1 := s.erya.deliveryPoll("evt-1")
	p2 := s.erya.deliveryPoll("evt-2")
	p3 := s.erya.deliveryPoll("evt-3")
	p4 := s.erya.deliveryPoll("evt-4")
	if p1 <= 0 || p1 >= p2 || p2 >= p3 || p3 >= p4 {
		t.Fatalf("phased events were not delivered on strictly later poll requests: evt1=%d evt2=%d evt3=%d evt4=%d", p1, p2, p3, p4)
	}
	step6Until(t, t.Context(), 2*time.Second, "erya polling continues after the last release", func() bool {
		return s.erya.pollCount() > p4+1
	})

	want := map[string]string{
		"static:evt-1": "positive",
		"static:evt-2": "positive",
		"static:evt-3": "retraction",
		"static:evt-4": "positive",
	}
	seen := make(map[string]string)
	for _, post := range s.erya.observationPostsSnapshot() {
		if post.StoryKey != step6StoryKey {
			continue
		}
		seen[post.EvidenceKey] = post.Polarity
		if post.EvidenceKey == "static:evt-3" && !post.IsRetracted {
			t.Fatalf("retraction observation is_retracted=false: %+v", post)
		}
	}
	for key, polarity := range want {
		if seen[key] != polarity {
			t.Fatalf("observation %s polarity=%q, want %q (seen=%v)", key, seen[key], polarity, seen)
		}
	}

	time.Sleep(100 * time.Millisecond)
	if got := s.r42.count(); got != 1 {
		t.Fatalf("r42 calls = %d, want 1 (cooldown must throttle reposts/retractions)", got)
	}

	snaps := s.neuronSnapshots(t)
	if len(snaps) != 1 || snaps[0].NeuronAddr != "neuron.euv_story_research" {
		t.Fatalf("neuron snapshots = %+v", snaps)
	}
	snap := snaps[0]
	if !snap.InCooldown || snap.SuppressedCount < 1 {
		t.Fatalf("neuron cooldown/suppressed = %v/%d, want true/>=1", snap.InCooldown, snap.SuppressedCount)
	}
	pos, neg := 0, 0
	var retraction *step6EvidenceLine
	for i := range snap.TopEvidence {
		line := &snap.TopEvidence[i]
		if line.MaxPos > 0 {
			pos++
		}
		if line.MaxNeg > 0 {
			neg++
			if line.EvidenceKey == "static:evt-3" {
				retraction = line
			}
		}
	}
	if pos < 2 || neg < 1 {
		t.Fatalf("top evidence pos/neg = %d/%d, want >=2/>=1 (%+v)", pos, neg, snap.TopEvidence)
	}
	if retraction == nil || retraction.MaxNeg <= 0 {
		t.Fatalf("persisted negative retraction evidence missing: %+v", snap.TopEvidence)
	}
	requests := s.r42.requestsSnapshot()
	if len(requests) != 1 {
		t.Fatalf("r42 requests = %+v, want 1", requests)
	}
	req := requests[0]
	if req.TopicKey != step6StoryKey || req.WorkflowPlan != "s3://machine-plans/r42/study.r42plan" {
		t.Fatalf("r42 request = %+v", req)
	}
	if req.Brief == "" || len(req.EvidenceLineage) == 0 {
		t.Fatalf("r42 request missing brief/evidence_lineage: %+v", req)
	}
}

func (s *step6Scenario) runProbe3(t *testing.T) {
	t.Helper()
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-1", 5*time.Second)
	s.waitForUnitLoaded(t, step6PeerUnitID)

	var armedFire time.Time
	step6Until(t, t.Context(), 5*time.Second, "story timeout armed before sleep", func() bool {
		state, ok := s.tryTimeoutState()
		if !ok || state.Phase != timeoutdomain.PhaseArmed || state.NextFireAt == nil {
			return false
		}
		armedFire = *state.NextFireAt
		return true
	})

	status, body := step6Do(s.server, http.MethodPost, "/api/v1/units/"+step6StaticUnitID+"/lifecycle", map[string]any{
		"action":          "sleep",
		"confirm_unit_id": step6StaticUnitID,
		"reason":          "operator sleep test",
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("sleep lifecycle status=%d body=%s", status, body)
	}
	step6Until(t, t.Context(), 3*time.Second, "timeout frozen while dormant", func() bool {
		ids, err := s.tryListActors("timeout_frozen")
		return err == nil && len(ids) == 1
	})

	// A peer with an equal erya subscription keeps the shared physical poll running.
	time.Sleep(80 * time.Millisecond)
	beforePolls := s.erya.pollCount()
	step6Until(t, t.Context(), 3*time.Second, "peer keeps the shared erya poll alive while A sleeps", func() bool {
		return s.erya.pollCount() > beforePolls
	})
	staticPostsWhileAsleep := s.observationPostCountForUnit(step6StaticUnitID)

	// Publish one new link upstream; B's poll must wake dormant A via the router.
	s.erya.addEvent("evt-wake-5", step6StoryKey, "breakthrough", "EU approves EUV supply chain funding")
	step6Until(t, t.Context(), 6*time.Second, "dormant unit wakes and ingests the new link", func() bool {
		return s.erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-wake-5") >= 1
	})
	s.waitForObservation(t, step6StoryKey, step6PeerUnitID+":evt-wake-5", 5*time.Second)
	step6Until(t, t.Context(), 5*time.Second, "timeout unfrozen after wake", func() bool {
		ids, err := s.tryListActors("timeout_frozen")
		return err == nil && len(ids) == 0
	})
	step6Until(t, t.Context(), 5*time.Second, "woken unit persisted ACTIVE", func() bool {
		rec, found := s.tryReadUnit(step6StaticUnitID)
		return found && rec.Status == store.UnitStatusActive
	})

	time.Sleep(80 * time.Millisecond)
	if got := s.erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-wake-5"); got != 1 {
		t.Fatalf("passively woken event ingested %d times, want exactly 1", got)
	}
	if got := s.observationPostCountForUnit(step6StaticUnitID); got != staticPostsWhileAsleep+1 {
		t.Fatalf("static ingestion posts after wake = %d, want %d", got, staticPostsWhileAsleep+1)
	}
	step6Until(t, t.Context(), 5*time.Second, "timeout rearmed with restored future deadline", func() bool {
		state, ok := s.tryTimeoutState()
		if !ok || state.Phase != timeoutdomain.PhaseArmed || state.NextFireAt == nil {
			return false
		}
		delta := state.NextFireAt.Sub(armedFire)
		return state.NextFireAt.After(time.Now()) && delta > -time.Minute && delta < time.Minute
	})
	step6Until(t, t.Context(), 3*time.Second, "wake evidence recorded in neuron lineage", func() bool {
		for _, snap := range s.neuronSnapshots(t) {
			for _, line := range snap.TopEvidence {
				if line.EvidenceKey == "static:evt-wake-5" {
					return true
				}
			}
		}
		return false
	})

	// Unmatched event travels the production ingress seam (wildprobe provider ->
	// collector -> physicalIngress -> router -> blindspot reservoir).
	var sample step6BlindspotResponse
	step6Until(t, t.Context(), 5*time.Second, "blindspot captures unmatched wild signal exactly once", func() bool {
		sample = s.blindspot(t)
		count := 0
		for _, item := range sample.Samples {
			if item.SignalID == "wild-evt-9" {
				count++
			}
		}
		return count == 1
	})
	status, body = step6Do(s.server, http.MethodGet, "/api/v1/blindspot/samples?limit=10", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("Owner blindspot status=%d body=%s", status, body)
	}
	if bytes.Contains(body, []byte("canary-secret-12345")) {
		t.Fatalf("blindspot sample leaked bearer token: %s", body)
	}
	if !bytes.Contains(body, []byte("wild-evt-9")) {
		t.Fatalf("blindspot sample missing wild-evt-9: %s", body)
	}
	viewerStatus, viewerBody := step6Do(s.server, http.MethodGet, "/api/v1/blindspot/samples", nil, map[string]string{
		"X-Nerv-Act-As-Type": "user",
		"X-Nerv-Act-As-ID":   "viewer-1",
	})
	if viewerStatus != http.StatusForbidden {
		t.Fatalf("viewer blindspot status=%d body=%s, want 403", viewerStatus, viewerBody)
	}
}

func (s *step6Scenario) runProbe4(t *testing.T) {
	t.Helper()
	step6Until(t, t.Context(), 12*time.Second, "r42 fired once before cold restart", func() bool {
		return s.r42.count() == 1
	})
	s.waitForUnitLoaded(t, step6PeerUnitID)
	s.erya.addEvent("evt-both-1", step6StoryKey, "repost", "both watches receive the shared physical poll")
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-both-1", 6*time.Second)
	s.waitForObservation(t, step6StoryKey, step6PeerUnitID+":evt-both-1", 6*time.Second)
	step6Until(t, t.Context(), 5*time.Second, "blindspot sample present before restart", func() bool {
		for _, item := range s.blindspot(t).Samples {
			if item.SignalID == "wild-evt-9" {
				return true
			}
		}
		return false
	})

	if got := s.erya.freshStreams(); got != 1 {
		t.Fatalf("fresh erya streams before restart = %d, want 1 coalesced stream", got)
	}
	s.erya.enableConcurrencyProbe(60 * time.Millisecond)
	pollsBeforeProbe := s.erya.pollCount()
	step6Until(t, t.Context(), 4*time.Second, "coalesced stream keeps polling before restart", func() bool {
		return s.erya.pollCount() >= pollsBeforeProbe+3
	})
	if got := s.erya.maxConcurrentPolls(); got > 1 {
		t.Fatalf("max concurrent erya polls before restart = %d, want 1 physical stream", got)
	}

	beforeSnaps := s.neuronSnapshots(t)
	if len(beforeSnaps) != 1 || !beforeSnaps[0].InCooldown {
		t.Fatalf("pre-restart neuron snapshots = %+v", beforeSnaps)
	}
	suppressedBefore := beforeSnaps[0].SuppressedCount
	beforeKeys := evidenceKeySet(beforeSnaps[0].TopEvidence)
	if len(beforeKeys) == 0 {
		t.Fatalf("pre-restart neuron lineage is empty")
	}

	preCursors := s.erya.pollCursorsFrom(0)
	if len(preCursors) == 0 {
		t.Fatal("no erya poll cursor recorded before restart")
	}
	lastCursor := preCursors[len(preCursors)-1]
	if lastCursor == "" || lastCursor == "0" {
		t.Fatalf("pre-restart erya cursor = %q, want nonzero persisted cursor", lastCursor)
	}
	logLenBeforeRestart := s.erya.pollLogLen()

	// Production cold restart with unchanged config/watch sources and SQLite DSN.
	s.server.stop(t)
	s.server = step6StartExecServer(t, s.opts, s.args)
	step6EnsureRoot(t, s.server)

	step6Until(t, t.Context(), 6*time.Second, "erya polls after cold restart", func() bool {
		return s.erya.pollLogLen() > logLenBeforeRestart
	})
	afterCursors := s.erya.pollCursorsFrom(logLenBeforeRestart)
	if len(afterCursors) == 0 || afterCursors[0] != lastCursor {
		t.Fatalf("first post-restart erya cursor = %q, want persisted %q", step6FirstOrEmpty(afterCursors), lastCursor)
	}
	if got := s.erya.freshStreams(); got != 1 {
		t.Fatalf("cold restart opened a fresh empty-cursor stream: fresh=%d, want 1", got)
	}
	s.erya.enableConcurrencyProbe(60 * time.Millisecond)
	pollsAfterRestart := s.erya.pollCount()
	step6Until(t, t.Context(), 4*time.Second, "coalesced stream keeps polling after restart", func() bool {
		return s.erya.pollCount() >= pollsAfterRestart+3
	})
	if got := s.erya.maxConcurrentPolls(); got > 1 {
		t.Fatalf("max concurrent erya polls after restart = %d, want 1 physical stream", got)
	}

	step6Until(t, t.Context(), 5*time.Second, "blindspot reservoir recovered after restart", func() bool {
		for _, item := range s.blindspot(t).Samples {
			if item.SignalID == "wild-evt-9" {
				return true
			}
		}
		return false
	})
	var restored []step6NeuronSnapshot
	step6Until(t, t.Context(), 5*time.Second, "neuron lineage and cooldown recovered", func() bool {
		restored = s.neuronSnapshots(t)
		if len(restored) != 1 || !restored[0].InCooldown {
			return false
		}
		keys := evidenceKeySet(restored[0].TopEvidence)
		for key := range beforeKeys {
			if !keys[key] {
				return false
			}
		}
		return true
	})

	s.erya.addEvent("evt-7", step6StoryKey, "repost", "Cold restart repost inside cooldown")
	s.waitForObservation(t, step6StoryKey, step6StaticUnitID+":evt-7", 6*time.Second)
	s.waitForObservation(t, step6StoryKey, step6PeerUnitID+":evt-7", 6*time.Second)
	step6Until(t, t.Context(), 6*time.Second, "post-restart neuron suppression advances", func() bool {
		snaps := s.neuronSnapshots(t)
		return len(snaps) == 1 && snaps[0].InCooldown && snaps[0].SuppressedCount > suppressedBefore
	})
	time.Sleep(100 * time.Millisecond)
	if got := s.r42.count(); got != 1 {
		t.Fatalf("r42 calls after cold restart = %d, want 1 (no duplicate research launch)", got)
	}
	if got := s.erya.observationPostCount(step6StoryKey, step6StaticUnitID+":evt-7"); got != 1 {
		t.Fatalf("post-restart static ingestion posts = %d, want 1", got)
	}
	if got := s.erya.observationPostCount(step6StoryKey, step6PeerUnitID+":evt-7"); got != 1 {
		t.Fatalf("post-restart peer ingestion posts = %d, want 1", got)
	}
}

func (s *step6Scenario) waitForObservation(t *testing.T, storyKey, evidenceKey string, timeout time.Duration) {
	t.Helper()
	step6Until(t, t.Context(), timeout, "erya observation "+evidenceKey, func() bool {
		return s.erya.observationPostCount(storyKey, evidenceKey) > 0
	})
}

func (s *step6Scenario) waitForUnitLoaded(t *testing.T, unitID string) {
	t.Helper()
	step6WaitUnitLoaded(t, s.server, unitID)
}

func step6WaitUnitLoaded(t *testing.T, srv *step6ExecServer, unitID string) {
	t.Helper()
	step6Until(t, t.Context(), 6*time.Second, "unit loaded "+unitID, func() bool {
		status, body := step6Do(srv, http.MethodGet, "/api/v1/units/"+unitID+"/topology", nil, nil)
		if status != http.StatusOK {
			return false
		}
		var response struct {
			Nodes []json.RawMessage `json:"nodes"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return false
		}
		return len(response.Nodes) > 0
	})
}

func step6WaitObservation(t *testing.T, ctx context.Context, erya *step6Erya, storyKey, evidenceKey string) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if erya.observationPostCount(storyKey, evidenceKey) > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for erya observation %s: %v (polls=%d fresh=%d)",
				evidenceKey, ctx.Err(), erya.pollCount(), erya.freshStreams())
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for erya observation %s (polls=%d fresh=%d)",
		evidenceKey, erya.pollCount(), erya.freshStreams())
}

func (s *step6Scenario) observationPostCountForUnit(unitID string) int {
	prefix := unitID + ":"
	count := 0
	for _, post := range s.erya.observationPostsSnapshot() {
		if post.StoryKey == step6StoryKey && strings.HasPrefix(post.EvidenceKey, prefix) {
			count++
		}
	}
	return count
}

func (s *step6Scenario) neuronSnapshots(t *testing.T) []step6NeuronSnapshot {
	t.Helper()
	status, body := step6Do(s.server, http.MethodGet, "/api/v1/units/"+step6StaticUnitID+"/neurons", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("GET neurons status=%d body=%s", status, body)
	}
	var snaps []step6NeuronSnapshot
	if err := json.Unmarshal(body, &snaps); err != nil {
		t.Fatalf("decode neurons: %v body=%s", err, body)
	}
	return snaps
}

func (s *step6Scenario) blindspot(t *testing.T) step6BlindspotResponse {
	status, body := step6Do(s.server, http.MethodGet, "/api/v1/blindspot/samples?limit=10", nil, nil)
	if status != http.StatusOK {
		return step6BlindspotResponse{}
	}
	var resp step6BlindspotResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode blindspot: %v body=%s", err, body)
	}
	return resp
}

func (s *step6Scenario) tryListActors(actorType string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := openCLIStore(ctx, s.opts, "sqlite", s.dsn)
	if err != nil {
		return nil, err
	}
	defer func() { _ = st.Close() }()
	return st.ListActors(ctx, actorType)
}

func (s *step6Scenario) tryReadUnit(unitID string) (store.UnitRecord, bool) {
	rec, found := step6TryReadUnit(s.opts, s.dsn, unitID)
	return rec, found
}

func (s *step6Scenario) tryTimeoutState() (timeoutdomain.TimeoutState, bool) {
	return step6TryTimeoutState(s.opts, s.dsn)
}

func step6TryReadUnit(opts Options, dsn, unitID string) (store.UnitRecord, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := openCLIStore(ctx, opts, "sqlite", dsn)
	if err != nil {
		return store.UnitRecord{}, false
	}
	defer func() { _ = st.Close() }()
	rec, found, err := st.GetUnit(ctx, unitID)
	if err != nil {
		return store.UnitRecord{}, false
	}
	return rec, found
}

func step6ReadUnitRecord(t *testing.T, opts Options, dsn, unitID string) (store.UnitRecord, bool) {
	t.Helper()
	var rec store.UnitRecord
	var found bool
	step6Until(t, t.Context(), 3*time.Second, "read unit "+unitID, func() bool {
		rec, found = step6TryReadUnit(opts, dsn, unitID)
		return found
	})
	return rec, found
}

func step6TryTimeoutState(opts Options, dsn string) (timeoutdomain.TimeoutState, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := openCLIStore(ctx, opts, "sqlite", dsn)
	if err != nil {
		return timeoutdomain.TimeoutState{}, false
	}
	defer func() { _ = st.Close() }()
	ids, err := st.ListActors(ctx, "timeout")
	if err != nil || len(ids) == 0 {
		return timeoutdomain.TimeoutState{}, false
	}
	sm, err := st.StateManager("timeout", ids[0])
	if err != nil {
		return timeoutdomain.TimeoutState{}, false
	}
	var state timeoutdomain.TimeoutState
	if err := sm.Get(ctx, timeoutgen.KeyTimeoutDomainState, &state); err != nil {
		return timeoutdomain.TimeoutState{}, false
	}
	return state, true
}

func step6FirstOrEmpty(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func step6Until(t *testing.T, ctx context.Context, timeout time.Duration, name string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(timeout)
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

func step6WaitCollected(t *testing.T, ctx context.Context, mu *sync.Mutex, collected map[string][]protocol.EventEnvelope, key string) {
	t.Helper()
	step6Until(t, ctx, 3*time.Second, "subscriber "+key+" receives snapshot", func() bool {
		return len(step6Collected(mu, collected, key)) > 0
	})
}

func step6Collected(mu *sync.Mutex, collected map[string][]protocol.EventEnvelope, key string) []protocol.EventEnvelope {
	mu.Lock()
	defer mu.Unlock()
	return append([]protocol.EventEnvelope(nil), collected[key]...)
}

// ---------------------------------------------------------------------------
// Direct collector-stack regression fixtures (QC-005/006/007/008/013/019)
// ---------------------------------------------------------------------------

type step6NeuronSnapshot struct {
	NeuronAddr      string              `json:"neuron_addr"`
	Potential       float64             `json:"potential"`
	Threshold       float64             `json:"threshold"`
	InCooldown      bool                `json:"in_cooldown"`
	SuppressedCount uint64              `json:"suppressed_count"`
	TopEvidence     []step6EvidenceLine `json:"top_evidence"`
}

type step6EvidenceLine struct {
	EvidenceKey string  `json:"evidence_key"`
	MaxPos      float64 `json:"max_pos"`
	MaxNeg      float64 `json:"max_neg"`
}

func evidenceKeySet(lines []step6EvidenceLine) map[string]bool {
	out := make(map[string]bool, len(lines))
	for _, line := range lines {
		out[line.EvidenceKey] = true
	}
	return out
}

type step6BlindspotResponse struct {
	Samples []struct {
		SignalID       string `json:"signal_id"`
		PayloadExcerpt string `json:"payload_excerpt"`
	} `json:"samples"`
	SeenCount         int64 `json:"seen_count"`
	DroppedQuotaCount int64 `json:"dropped_quota_count"`
}

type step6FakeCollectorHost struct {
	mu    sync.Mutex
	specs map[string]spi.CollectorSpec
	sinks map[string]spi.EventSink
}

func newStep6FakeCollectorHost() *step6FakeCollectorHost {
	return &step6FakeCollectorHost{
		specs: make(map[string]spi.CollectorSpec),
		sinks: make(map[string]spi.EventSink),
	}
}

func (f *step6FakeCollectorHost) Start(_ context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	f.mu.Lock()
	f.specs[spec.ID] = spec
	f.sinks[spec.ID] = sink
	f.mu.Unlock()
	return nil
}

func (f *step6FakeCollectorHost) Stop(_ context.Context, collectorID string) error {
	f.mu.Lock()
	delete(f.specs, collectorID)
	delete(f.sinks, collectorID)
	f.mu.Unlock()
	return nil
}

func (f *step6FakeCollectorHost) Kind() string { return "fake" }

func (f *step6FakeCollectorHost) physicalID(signalType, configSubstr string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, spec := range f.specs {
		if spec.SignalType == signalType && strings.Contains(string(spec.ConfigJSON), configSubstr) {
			return id
		}
	}
	return ""
}

func (f *step6FakeCollectorHost) emit(signalType, configSubstr string, ev protocol.EventEnvelope) bool {
	f.mu.Lock()
	var sink spi.EventSink
	for id, spec := range f.specs {
		if spec.SignalType == signalType && strings.Contains(string(spec.ConfigJSON), configSubstr) {
			sink = f.sinks[id]
			break
		}
	}
	f.mu.Unlock()
	if sink == nil {
		return false
	}
	_ = sink(context.Background(), ev)
	return true
}

type step6CollectorStack struct {
	store     store.Store
	cursors   *sensorCursorMirror
	fake      *step6FakeCollectorHost
	host      *configAwareCollectorHost
	coalescer *thalamus.VirtualSensorCoalescer
}

func step6NewCollectorStack(t *testing.T, st store.Store) *step6CollectorStack {
	t.Helper()
	cursors := newSensorCursorMirror(st)
	fake := newStep6FakeCollectorHost()
	bridge := newPluginActionBridge()
	bridge.setStore(st)
	host := &configAwareCollectorHost{
		bridge:  bridge,
		cursors: cursors,
		now:     time.Now,
		store:   st,
	}
	coalescer := thalamus.NewVirtualSensorCoalescer(&virtualSensorTrackingHost{
		CollectorHost: fake,
		mirror:        cursors,
		ingress:       &physicalIngress{host: host},
	})
	host.coalescer = coalescer
	t.Cleanup(func() { _ = coalescer.Close(context.Background()) })
	return &step6CollectorStack{
		store:     st,
		cursors:   cursors,
		fake:      fake,
		host:      host,
		coalescer: coalescer,
	}
}

func step6TestSpec(signalType, config string, guarantee spi.DeliveryGuarantee) spi.CollectorSpec {
	return spi.CollectorSpec{
		Provider:     "fake",
		SignalType:   signalType,
		Execution:    spi.ExecutionPureNetworkIO,
		Guarantee:    guarantee,
		PollInterval: 20 * time.Millisecond,
		ConfigJSON:   []byte(config),
	}
}

func step6SeedUnit(t *testing.T, st store.Store, unitID string) {
	t.Helper()
	now := time.Now().UTC().Add(-time.Second).Truncate(time.Microsecond)
	rec := store.UnitRecord{
		UnitID:       unitID,
		PlanRevision: "rev1",
		SourcePath:   unitID + ".nerv.hcl",
		Status:       store.UnitStatusActive,
		AuthzEpoch:   1,
		CreatedAt:    now,
		UpdatedAt:    now,
		DirPath:      "/",
		Visibility:   store.VisibilityPublic,
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("invalid unit fixture %s: %v", unitID, err)
	}
	if err := st.UpsertUnit(context.Background(), rec); err != nil {
		t.Fatalf("seed unit %s: %v", unitID, err)
	}
}

func step6SnapshotEvent(eventID, signalType, resourceKey string, pr int) protocol.EventEnvelope {
	payload := fmt.Sprintf(`{"pr_number":%d,"state":"open"}`, pr)
	return step6RawEvent(eventID, signalType, "pr", resourceKey, payload)
}

type step6CursorHookStore struct {
	store.Store
	onLoad func(id string)

	mu            sync.Mutex
	failSaveOnce  map[string]bool
	failSaveCount map[string]int
}

func (s *step6CursorHookStore) LoadCursor(ctx context.Context, collectorID string) (string, bool, error) {
	value, ok, err := s.Store.LoadCursor(ctx, collectorID)
	if err != nil {
		return value, ok, err
	}
	if s.onLoad != nil {
		s.onLoad(collectorID)
	}
	return value, ok, nil
}

func (s *step6CursorHookStore) SaveCursor(ctx context.Context, collectorID, cursor string) error {
	s.mu.Lock()
	if s.failSaveOnce[collectorID] {
		delete(s.failSaveOnce, collectorID)
		s.mu.Unlock()
		return errors.New("injected one-time alias write failure")
	}
	if s.failSaveCount != nil {
		key := collectorID + "\x00" + cursor
		if n := s.failSaveCount[key]; n > 0 {
			s.failSaveCount[key] = n - 1
			s.mu.Unlock()
			return errors.New("injected alias write failure")
		}
	}
	s.mu.Unlock()
	return s.Store.SaveCursor(ctx, collectorID, cursor)
}

// step6WildProvider is a bounded test plugin that emits one event with an
// unmatched signal type from a real production collector poll, exercising the
// physical ingress -> HybridRouter -> blindspot reservoir seam.
type step6WildProvider struct{}

func (*step6WildProvider) Name() string { return "wildprobe" }

func (*step6WildProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindSignal,
		Provider:  "wildprobe",
		TypeName:  "wildprobe_feed",
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"base_url": {Name: "base_url", Type: cty.String},
		},
		Outputs: map[string]cty.Type{
			"entity_key":  cty.String,
			"note":        cty.String,
			"occurred_at": cty.String,
		},
	}}
}

func (*step6WildProvider) NewPoller(_ plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(_ context.Context, cursor string) (plugin.PollResult, error) {
		if strings.TrimSpace(cursor) != "" {
			return plugin.PollResult{NextCursor: cursor}, nil
		}
		ev := step6RawEvent("wild-evt-9", "wildprobe_unmatched", "feed", "wild-key",
			`{"entity_key":"wild-key","note":"Authorization: Bearer canary-secret-12345","unexpected":"signal"}`)
		at := time.Now().UTC()
		ev.OccurredAt = &at
		return plugin.PollResult{
			Events:     []plugin.EventEnvelope{ev},
			NextCursor: "wild-1",
		}, nil
	}, nil
}

func (*step6WildProvider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("wildprobe: unsupported action type %q", actionType)
}

// ---------------------------------------------------------------------------
// HCL fixtures and loopback fake upstreams
// ---------------------------------------------------------------------------

func step6StaticUnitHCL(eryaURL, r42URL, wildURL string) string {
	return fmt.Sprintf(`
signal "erya_context_linked" "links" {
  base_url = %q
  token_ref = secret.erya.ref
  poll_interval = "20ms"
}

signal "wildprobe_feed" "feed" {
  base_url = %q
  poll_interval = "20ms"
}

reflex "erya_record_observation" "record" {
  on = signal.erya_context_linked.links
  base_url = %q
  token_ref = secret.erya.ref
  story_key = self.event.entity_key
  evidence_key = self.event.event_id
  polarity = self.event.relation == "retraction" ? "retraction" : "positive"
  summary = self.event.relation
  topic = "china_euv_supply_chain"
  is_retracted = self.event.relation == "retraction"
  artifact_ref = self.event.event_id
}

neuron "euv_story_research" {
  key_by = string
  threshold = 0.5
  decay = "2h"
  cooldown = { mute_for = "1h" }

  input "entry" {
    from = signal.erya_context_linked.links
    key = self.event.entity_key
    score = self.event.relation == "retraction" ? -1.0 : 1.0
    evidence_key = self.event.event_id
  }

  emit "launch_study" {
    headline = self.event.relation
    evidence_key = self.event.event_id
  }
}

reflex "r42_new_research" "study" {
  on = neuron.euv_story_research.fired["launch_study"]
  base_url = %q
  token_ref = secret.r42.ref
  topic_key = self.key
  workflow_plan = "s3://machine-plans/r42/study.r42plan"
  brief = self.event.headline
  evidence_lineage = [self.event.evidence_key]
}

gate "story_watch" {
  key_by = string
  on "entry" {
    from = signal.erya_context_linked.links
    key = self.event.entity_key
  }
  merge {
    last_seen = max_time(on.entry.occurred_at)
  }
  derived {
    open = last_seen != null
  }
  gc {
    when = open == false
    idle_for = "7d"
  }
}

gate "wild_watch" {
  key_by = string
  on "entry" {
    from = signal.wildprobe_feed.feed
    key = self.event.entity_key
  }
  merge {
    last_seen = max_time(on.entry.occurred_at)
  }
  derived {
    open = last_seen != null
  }
  gc {
    when = open == false
    idle_for = "7d"
  }
}

timeout "story_timeout" {
  while = gate.story_watch.open
  after = "1h"
}
`, eryaURL, wildURL, eryaURL, r42URL)
}

func step6PeerHCL(eryaURL string) string {
	return fmt.Sprintf(`
signal "erya_context_linked" "links" {
  base_url = %q
  token_ref = secret.erya.ref
  poll_interval = "20ms"
}

reflex "erya_record_observation" "record" {
  on = signal.erya_context_linked.links
  base_url = %q
  token_ref = secret.erya.ref
  story_key = self.event.entity_key
  evidence_key = self.event.event_id
  polarity = self.event.relation == "retraction" ? "retraction" : "positive"
  summary = self.event.relation
  topic = "china_euv_supply_chain"
  is_retracted = self.event.relation == "retraction"
  artifact_ref = self.event.event_id
}
`, eryaURL, eryaURL)
}

func step6MinimalEryaHCL(eryaURL string) string {
	return fmt.Sprintf(`
signal "erya_context_linked" "links" {
  base_url = %q
  token_ref = secret.erya.ref
  poll_interval = "20ms"
}

reflex "erya_record_observation" "record" {
  on = signal.erya_context_linked.links
  base_url = %q
  token_ref = secret.erya.ref
  story_key = self.event.entity_key
  evidence_key = self.event.event_id
  polarity = self.event.relation == "retraction" ? "retraction" : "positive"
  summary = self.event.relation
  topic = "china_euv_supply_chain"
  is_retracted = self.event.relation == "retraction"
  artifact_ref = self.event.event_id
}
`, eryaURL, eryaURL)
}

func step6RawEvent(eventID, signalType, signalName, resourceKey, payload string) protocol.EventEnvelope {
	now := time.Now().UTC()
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		SignalType:   signalType,
		SignalName:   signalName,
		ResourceKey:  resourceKey,
		Payload:      []byte(payload),
	}
}

type step6ChannelWriter struct {
	out chan string
}

func (w step6ChannelWriter) Write(p []byte) (int, error) {
	select {
	case w.out <- string(p):
	default:
	}
	return len(p), nil
}

type step6SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *step6SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *step6SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type step6LoopbackTransport struct {
	base *http.Transport
}

func (t *step6LoopbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("step6: request URL is nil")
	}
	host := req.URL.Hostname()
	if host != "localhost" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("step6: refusing non-loopback test request to %q", host)
		}
	}
	return t.base.RoundTrip(req)
}

func (t *step6LoopbackTransport) CloseIdleConnections() {
	if t != nil && t.base != nil {
		t.base.CloseIdleConnections()
	}
}

type step6EryaEvent struct {
	EventID    string         `json:"event_id"`
	EntityKey  string         `json:"entity_key"`
	Relation   string         `json:"relation"`
	OccurredAt string         `json:"occurred_at"`
	Payload    map[string]any `json:"payload"`
}

type step6Observation struct {
	StoryKey    string `json:"story_key"`
	EvidenceKey string `json:"evidence_key"`
	Polarity    string `json:"polarity"`
	Summary     string `json:"summary"`
	Topic       string `json:"topic"`
	IsRetracted bool   `json:"is_retracted"`
	ArtifactRef string `json:"artifact_ref"`
}

type step6Erya struct {
	fake *httptest.Server

	mu            sync.Mutex
	events        []step6EryaEvent
	pending       map[string]step6EryaEvent
	observations  map[string]step6Observation
	obsOrder      []string
	postLog       []step6Observation
	byOp          map[string]string
	polls         int64
	pollCursors   []string
	deliveryPolls map[string]int64
	freshStarts   int
	seq           int
	inFlight      int
	maxInFlight   int
	holdFirstPoll time.Duration
}

func newStep6EryaServer(t *testing.T, e *step6Erya) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(e.serveHTTP))
	t.Cleanup(srv.Close)
	return srv
}

func (e *step6Erya) addEvent(eventID, entityKey, relation, headline string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, e.newEryaEventLocked(eventID, entityKey, relation, headline))
}

func (e *step6Erya) stageEvent(eventID, entityKey, relation, headline string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending == nil {
		e.pending = make(map[string]step6EryaEvent)
	}
	e.pending[eventID] = e.newEryaEventLocked(eventID, entityKey, relation, headline)
}

func (e *step6Erya) releaseEvent(eventID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	event, ok := e.pending[eventID]
	if !ok {
		return false
	}
	delete(e.pending, eventID)
	e.events = append(e.events, event)
	return true
}

func (e *step6Erya) newEryaEventLocked(eventID, entityKey, relation, headline string) step6EryaEvent {
	return step6EryaEvent{
		EventID:    eventID,
		EntityKey:  entityKey,
		Relation:   relation,
		OccurredAt: time.Now().UTC().Format(time.RFC3339Nano),
		Payload: map[string]any{
			"headline":     headline,
			"polarity":     map[bool]string{true: "retraction", false: "positive"}[relation == "retraction"],
			"is_retracted": relation == "retraction",
		},
	}
}

func (e *step6Erya) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/events/context-links":
		e.handlePoll(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/observations":
		e.handleObservation(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/observations/by-op/"):
		e.handleObservationReconcile(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (e *step6Erya) handlePoll(w http.ResponseWriter, r *http.Request) {
	cursor := strings.TrimSpace(r.URL.Query().Get("cursor"))
	offset, err := strconv.Atoi(cursor)
	if err != nil || offset < 0 {
		offset = 0
	}
	e.mu.Lock()
	e.polls++
	if cursor == "" || cursor == "0" {
		e.freshStarts++
	}
	e.inFlight++
	if e.inFlight > e.maxInFlight {
		e.maxInFlight = e.inFlight
	}
	hold := e.holdFirstPoll
	if hold > 0 {
		e.holdFirstPoll = 0
	}
	e.mu.Unlock()
	if hold > 0 {
		// A single physical stream never overlaps poll requests; two independent
		// poll loops with the same advanced cursor would overlap here.
		time.Sleep(hold)
	}
	e.mu.Lock()
	if offset > len(e.events) {
		offset = len(e.events)
	}
	events := append([]step6EryaEvent(nil), e.events[offset:]...)
	next := strconv.Itoa(len(e.events))
	e.pollCursors = append(e.pollCursors, cursor)
	if e.deliveryPolls == nil {
		e.deliveryPolls = make(map[string]int64)
	}
	for _, event := range events {
		if _, seen := e.deliveryPolls[event.EventID]; !seen {
			e.deliveryPolls[event.EventID] = e.polls
		}
	}
	e.inFlight--
	e.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"events":      events,
		"next_cursor": next,
	})
}

func (e *step6Erya) handleObservation(w http.ResponseWriter, r *http.Request) {
	var payload step6Observation
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "bad observation", http.StatusBadRequest)
		return
	}
	opID := r.Header.Get("Idempotency-Key")
	e.mu.Lock()
	e.postLog = append(e.postLog, payload)
	if opID != "" {
		if existing, ok := e.byOp[opID]; ok {
			e.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"observation_id": existing})
			return
		}
	}
	e.seq++
	id := fmt.Sprintf("obs-%d", e.seq)
	if opID != "" {
		if e.byOp == nil {
			e.byOp = make(map[string]string)
		}
		e.byOp[opID] = id
	}
	if e.observations == nil {
		e.observations = make(map[string]step6Observation)
	}
	key := payload.StoryKey + "|" + payload.EvidenceKey + "|" + payload.Polarity
	if _, exists := e.observations[key]; !exists {
		e.observations[key] = payload
		e.obsOrder = append(e.obsOrder, key)
	}
	e.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{"observation_id": id})
}

func (e *step6Erya) handleObservationReconcile(w http.ResponseWriter, r *http.Request) {
	opID := strings.TrimPrefix(r.URL.Path, "/api/v1/observations/by-op/")
	e.mu.Lock()
	id, ok := e.byOp[opID]
	e.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"observation_id": id})
}

func (e *step6Erya) observationPostsSnapshot() []step6Observation {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]step6Observation(nil), e.postLog...)
}

func (e *step6Erya) observationPostCount(storyKey, evidenceKey string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	count := 0
	for _, post := range e.postLog {
		if post.StoryKey == storyKey && post.EvidenceKey == evidenceKey {
			count++
		}
	}
	return count
}

func (e *step6Erya) pollCount() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.polls
}

func (e *step6Erya) freshStreams() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.freshStarts
}

func (e *step6Erya) maxConcurrentPolls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.maxInFlight
}

func (e *step6Erya) enableConcurrencyProbe(hold time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maxInFlight = 0
	e.holdFirstPoll = hold
}

func (e *step6Erya) pollLogLen() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.pollCursors)
}

func (e *step6Erya) pollCursorsFrom(index int) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if index < 0 {
		index = 0
	}
	if index > len(e.pollCursors) {
		index = len(e.pollCursors)
	}
	return append([]string(nil), e.pollCursors[index:]...)
}

func (e *step6Erya) deliveryPoll(eventID string) int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.deliveryPolls[eventID]
}

type step6ResearchRequest struct {
	TopicKey        string          `json:"topic_key"`
	WorkflowPlan    string          `json:"workflow_plan"`
	Brief           string          `json:"brief"`
	Inputs          json.RawMessage `json:"inputs,omitempty"`
	EvidenceLineage json.RawMessage `json:"evidence_lineage,omitempty"`
}

type step6R42 struct {
	fake *httptest.Server

	mu    sync.Mutex
	calls []step6ResearchRequest
	seq   int
}

func newStep6R42Server(t *testing.T, s *step6R42) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(srv.Close)
	return srv
}

func (s *step6R42) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/researches":
		var payload step6ResearchRequest
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad research", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.calls = append(s.calls, payload)
		s.seq++
		id := fmt.Sprintf("research-%d", s.seq)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"research_id": id, "status": "queued"})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/researches/"):
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"research_id": "research-1", "status": "running"})
	default:
		http.NotFound(w, r)
	}
}

func (s *step6R42) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *step6R42) requestsSnapshot() []step6ResearchRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]step6ResearchRequest(nil), s.calls...)
}
