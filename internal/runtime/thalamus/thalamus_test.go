package thalamus_test

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestThalamus_Adversarial(t *testing.T) {
	// Probe 1: 50 equivalent subscribers coalesce to one physical collector, duplicate IDs and invalid config fail closed, sink errors aggregate, and ref-counted Stop releases physically only at zero.
	// Probe 2: 10k dormant plus 500 active hybrid routing, multi-keyword rules per unit, sorted dedupe output, and ClaimCheck empty-payload safety.
	// Probe 3: unmatched signals sample into blindspot.Reservoir while matched signals never enter it.
	// Probe 4: hot re-registration, terminal status removal, failed physical Start rollback, and invalid registration rollback.
	// Probe 5: concurrent Start/Stop/fanOut and RegisterUnit/Route under -race, plus forbidden-import checks.
	t.Run("Probe1_CoalescerMergeRefCount", testCoalescerMergeAndRefCount)
	t.Run("Probe2_10kDormantHybridRoutingAndClaimCheck", testHybridRouting10kDormant)
	t.Run("Probe3_UnmatchedBlindspotSampling", testRouteAndSample)
	t.Run("Probe4_HotUpdateTerminalRemovalAndStartRollback", testHotUpdateAndRollback)
	t.Run("Probe5_ConcurrencyAndForbiddenImports", testConcurrencyAndImports)
}

func testCoalescerMergeAndRefCount(t *testing.T) {
	ctx := t.Context()
	host := newFakeCollectorHost("fake")
	coalescer := thalamus.NewVirtualSensorCoalescer(host)
	if got := coalescer.Kind(); got != "thalamus:fake" {
		t.Fatalf("Kind() = %q, want thalamus:fake", got)
	}

	const subscriberCount = 50
	errSink := errors.New("sink failed")
	configs := []string{
		`{"repo":"a","org":"b","filters":{"state":"open","lang":"go"}}`,
		`{"filters":{"lang":"go","state":"open"},"org":"b","repo":"a"}`,
	}
	recorders := make([]*sinkRecorder, subscriberCount)
	specs := make([]spi.CollectorSpec, subscriberCount)
	for i := 0; i < subscriberCount; i++ {
		var sinkErr error
		if i == 24 {
			sinkErr = errSink
		}
		recorders[i] = newSinkRecorder(sinkErr)
		specs[i] = subscribeSpec(fmt.Sprintf("sub-%02d", i), configs[i%len(configs)])
		if err := coalescer.Start(ctx, specs[i], recorders[i].sink); err != nil {
			t.Fatalf("Start(%s): %v", specs[i].ID, err)
		}
	}
	if got := host.startCount(); got != 1 {
		t.Fatalf("physical Start calls = %d, want 1", got)
	}
	physical := host.firstStart(t)
	if !strings.HasPrefix(physical.ID, "vs:") || len(physical.ID) != len("vs:")+16 {
		t.Fatalf("virtual sensor ID = %q, want vs:<16 hex>", physical.ID)
	}
	if physical.Provider != "github" || physical.SignalType != "issue" ||
		physical.Execution != spi.ExecutionPureNetworkIO || physical.Guarantee != spi.DeliveryEvent ||
		physical.PollInterval != 15*time.Second {
		t.Fatalf("virtual spec lost fields: %+v", physical)
	}
	if got, want := string(physical.ConfigJSON), `{"filters":{"lang":"go","state":"open"},"org":"b","repo":"a"}`; got != want {
		t.Fatalf("canonical ConfigJSON = %s, want %s", got, want)
	}

	duplicateErr := coalescer.Start(ctx, subscribeSpec("sub-00", `{"repo":"different"}`), recorders[0].sink)
	if !errors.Is(duplicateErr, thalamus.ErrSubscriberAlreadyRunning) {
		t.Fatalf("duplicate Start error = %v, want ErrSubscriberAlreadyRunning", duplicateErr)
	}
	if host.startCount() != 1 {
		t.Fatalf("duplicate subscriber started a new physical collector: starts=%d", host.startCount())
	}
	for _, badSpec := range []spi.CollectorSpec{
		subscribeSpec("sub-invalid-json", `{"repo":`),
		subscribeSpec("sub-trailing-json", `{"a":1}{"b":2}`),
		{ID: "sub-invalid-spec", Provider: "", SignalType: "issue", Execution: spi.ExecutionPureNetworkIO, Guarantee: spi.DeliveryEvent},
	} {
		if err := coalescer.Start(ctx, badSpec, recorders[0].sink); err == nil {
			t.Fatalf("Start(%s) succeeded, want validation error", badSpec.ID)
		}
	}
	if err := coalescer.Start(ctx, subscribeSpec("sub-nil-sink", `{"x":1}`), nil); err == nil {
		t.Fatal("Start with nil sink succeeded, want error")
	}

	ev := protocol.EventEnvelope{
		EventID:      "event-1",
		RootEventIDs: []string{"event-1"},
		SignalType:   "issue",
		SignalName:   "issue.opened",
		ResourceKey:  "repo/a",
		ObservedAt:   testEpoch(),
		Payload:      []byte("payload"),
	}
	emitErr := host.emit(ctx, physical.ID, ev)
	if !errors.Is(emitErr, errSink) {
		t.Fatalf("fanOut error = %v, want wrapped sink error", emitErr)
	}
	for i, recorder := range recorders {
		if got := recorder.eventCount(ev.EventID); got != 1 {
			t.Fatalf("subscriber %d received %d events, want 1", i, got)
		}
	}

	for i := 0; i < subscriberCount-1; i++ {
		if err := coalescer.Stop(ctx, specs[i].ID); err != nil {
			t.Fatalf("Stop(%s): %v", specs[i].ID, err)
		}
	}
	if got := host.stopCount(); got != 0 {
		t.Fatalf("physical Stop calls before last subscriber = %d, want 0", got)
	}
	if err := coalescer.Stop(ctx, specs[subscriberCount-1].ID); err != nil {
		t.Fatalf("Stop(last): %v", err)
	}
	if got := host.stopCount(); got != 1 {
		t.Fatalf("physical Stop calls after last subscriber = %d, want 1", got)
	}
	if err := coalescer.Stop(ctx, specs[subscriberCount-1].ID); err != nil {
		t.Fatalf("idempotent Stop: %v", err)
	}
	if got := host.stopCount(); got != 1 {
		t.Fatalf("idempotent Stop changed physical Stop count to %d", got)
	}
	if err := coalescer.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := host.closeCallCount(); got != 1 {
		t.Fatalf("underlying Close calls = %d, want 1", got)
	}
	if err := coalescer.Close(ctx); err != nil {
		t.Fatalf("idempotent Close: %v", err)
	}
	if got := host.closeCallCount(); got != 1 {
		t.Fatalf("idempotent Close changed underlying Close calls to %d", got)
	}
	if err := coalescer.Start(ctx, subscribeSpec("after-close", `{"z":1}`), recorders[0].sink); !errors.Is(err, thalamus.ErrCoalescerClosed) {
		t.Fatalf("Start after Close error = %v, want ErrCoalescerClosed", err)
	}

	emptyHost := newFakeCollectorHost("fake")
	emptyCoalescer := thalamus.NewVirtualSensorCoalescer(emptyHost)
	emptyConfigs := [][]byte{nil, []byte(""), []byte("   "), []byte("{}")}
	emptyIDs := make([]string, len(emptyConfigs))
	for i, config := range emptyConfigs {
		spec := subscribeSpec(fmt.Sprintf("empty-%d", i), "")
		spec.ConfigJSON = config
		emptyIDs[i] = spec.ID
		if err := emptyCoalescer.Start(ctx, spec, newSinkRecorder(nil).sink); err != nil {
			t.Fatalf("Start(empty-%d): %v", i, err)
		}
	}
	if got := emptyHost.startCount(); got != 1 {
		t.Fatalf("nil/empty ConfigJSON physical Start calls = %d, want 1", got)
	}
	if got := string(emptyHost.firstStart(t).ConfigJSON); got != "{}" {
		t.Fatalf("empty config canonical bytes = %q, want {}", got)
	}
	for i := 0; i < len(emptyIDs)-1; i++ {
		if err := emptyCoalescer.Stop(ctx, emptyIDs[i]); err != nil {
			t.Fatalf("Stop(%s): %v", emptyIDs[i], err)
		}
	}
	if got := emptyHost.stopCount(); got != 0 {
		t.Fatalf("empty coalescer stopped early: %d", got)
	}
	if err := emptyCoalescer.Close(ctx); err != nil {
		t.Fatalf("Close empty coalescer: %v", err)
	}
	if got := emptyHost.stopCount(); got != 1 {
		t.Fatalf("Close active sensor physical Stop calls = %d, want 1", got)
	}
	if got := emptyHost.closeCallCount(); got != 1 {
		t.Fatalf("empty coalescer underlying Close calls = %d, want 1", got)
	}
}

func buildMixedRouter(tb testing.TB) (*thalamus.HybridRouter, protocol.EventEnvelope) {
	tb.Helper()
	router := thalamus.NewHybridRouter()
	for i := 0; i < 10000; i++ {
		unitID := fmt.Sprintf("dormant-%05d", i)
		must(tb, router.RegisterUnit(unitID, store.UnitStatusDormant, []thalamus.RouteRule{{
			SignalType:  "news",
			ResourceKey: fmt.Sprintf("res-%05d", i),
		}}))
	}
	for i := 0; i < 499; i++ {
		unitID := fmt.Sprintf("active-%03d", i)
		must(tb, router.RegisterUnit(unitID, store.UnitStatusActive, []thalamus.RouteRule{{
			SignalType:  "news",
			ResourceKey: fmt.Sprintf("act-%03d", i),
		}}))
	}
	must(tb, router.RegisterUnit("active-keyword", store.UnitStatusActive, []thalamus.RouteRule{
		{SignalType: "news", Keyword: "Alpha"},
		{SignalType: "news", Keyword: "Beta"},
	}))
	ev := protocol.EventEnvelope{
		EventID:      "ev-route",
		RootEventIDs: []string{"ev-route"},
		SignalType:   "news",
		SignalName:   "news.flash",
		ResourceKey:  "res-00042",
		ObservedAt:   testEpoch(),
		Payload:      []byte("Breaking ALPHA report"),
	}
	return router, ev
}

func testHybridRouting10kDormant(t *testing.T) {
	router, ev := buildMixedRouter(t)
	routeStart := time.Now()
	firstResult := router.Route(ev)
	routeElapsed := time.Since(routeStart)
	assertRouteResult(t, firstResult, []string{"active-keyword"}, []string{"dormant-00042"}, true)
	if routeElapsed >= 5*time.Millisecond {
		t.Fatalf("single-route latency = %s, want < 5ms", routeElapsed)
	}

	betaEvent := ev
	betaEvent.EventID = "ev-route-beta"
	betaEvent.Payload = []byte("breaking BETA report")
	assertRouteResult(t, router.Route(betaEvent), []string{"active-keyword"}, []string{"dormant-00042"}, true)

	bothKeywords := ev
	bothKeywords.Payload = []byte("alpha and beta in one payload")
	assertRouteResult(t, router.Route(bothKeywords), []string{"active-keyword"}, []string{"dormant-00042"}, true)

	gammaEvent := ev
	gammaEvent.Payload = []byte("breaking gamma report")
	assertRouteResult(t, router.Route(gammaEvent), []string{}, []string{"dormant-00042"}, true)

	claimDormant := ev
	claimDormant.EventID = "ev-claim-dormant"
	claimDormant.Payload = nil
	claimDormant.PayloadRef = testDigest
	assertRouteResult(t, router.Route(claimDormant), []string{}, []string{"dormant-00042"}, true)

	claimActive := ev
	claimActive.EventID = "ev-claim-active"
	claimActive.ResourceKey = "act-007"
	claimActive.Payload = nil
	claimActive.PayloadRef = testDigest
	assertRouteResult(t, router.Route(claimActive), []string{"active-007"}, []string{}, true)

	claimUnknown := ev
	claimUnknown.EventID = "ev-claim-unknown"
	claimUnknown.ResourceKey = "res-99999"
	claimUnknown.Payload = nil
	claimUnknown.PayloadRef = testDigest
	assertRouteResult(t, router.Route(claimUnknown), []string{}, []string{}, false)

	sortRouter := thalamus.NewHybridRouter()
	must(t, sortRouter.RegisterUnit("z-active", store.UnitStatusActive, []thalamus.RouteRule{
		{SignalType: "s", ResourceKey: "r"},
		{SignalType: "s", ResourceKey: ""},
	}))
	must(t, sortRouter.RegisterUnit("a-active", store.UnitStatusActive, []thalamus.RouteRule{{SignalType: "s", ResourceKey: "r"}}))
	must(t, sortRouter.RegisterUnit("m-dormant", store.UnitStatusDormant, []thalamus.RouteRule{{SignalType: "s", ResourceKey: "r"}}))
	must(t, sortRouter.RegisterUnit("b-dormant", store.UnitStatusDormant, []thalamus.RouteRule{{SignalType: "s", ResourceKey: "r"}}))
	sortResult := sortRouter.Route(protocol.EventEnvelope{SignalType: "s", ResourceKey: "r", Payload: []byte("x")})
	assertRouteResult(t, sortResult, []string{"a-active", "z-active"}, []string{"b-dormant", "m-dormant"}, true)
}

func testRouteAndSample(t *testing.T) {
	ctx := t.Context()
	mem := store.NewMemStore()
	t.Cleanup(func() { must(t, mem.Close()) })
	epoch := testEpoch()
	reservoir, err := blindspot.NewReservoir(mem, blindspot.ReservoirConfig{
		Capacity:            16,
		MaxSamplesPerMinute: 100,
		Seed:                7,
		Now:                 func() time.Time { return epoch },
	})
	must(t, err)

	router := thalamus.NewHybridRouter()
	must(t, router.RegisterUnit("u-active", store.UnitStatusActive, []thalamus.RouteRule{{
		SignalType:  "github",
		ResourceKey: "repo/a",
	}}))

	wildEvent := protocol.EventEnvelope{
		EventID:      "wild-1",
		RootEventIDs: []string{"wild-1"},
		SignalType:   "github",
		SignalName:   "issue.created",
		ResourceKey:  "repo/unknown",
		ObservedAt:   epoch,
		Payload:      []byte("unmatched payload"),
	}
	result, retained, err := router.RouteAndSample(ctx, wildEvent, reservoir)
	must(t, err)
	if result.Matched || !retained {
		t.Fatalf("unmatched RouteAndSample = matched:%v retained:%v, want false,true", result.Matched, retained)
	}
	samples, seen, dropped, err := reservoir.ListSamples(ctx, "global", 0)
	must(t, err)
	if seen != 1 || dropped != 0 || len(samples) != 1 {
		t.Fatalf("reservoir after wild event: seen=%d dropped=%d samples=%d", seen, dropped, len(samples))
	}
	if samples[0].SignalID != "wild-1" || samples[0].SignalType != "github" ||
		samples[0].SignalName != "issue.created" || samples[0].ResourceKey != "repo/unknown" ||
		samples[0].PayloadExcerpt != "unmatched payload" {
		t.Fatalf("unexpected blindspot sample: %+v", samples[0])
	}

	hitEvent := wildEvent
	hitEvent.EventID = "hit-1"
	hitEvent.ResourceKey = "repo/a"
	result, retained, err = router.RouteAndSample(ctx, hitEvent, reservoir)
	must(t, err)
	if !result.Matched || retained {
		t.Fatalf("matched RouteAndSample = matched:%v retained:%v, want true,false", result.Matched, retained)
	}
	_, seen, _, err = reservoir.ListSamples(ctx, "global", 0)
	must(t, err)
	if seen != 1 {
		t.Fatalf("matched event entered blindspot reservoir: seen=%d", seen)
	}

	emptyPayload := wildEvent
	emptyPayload.EventID = "wild-empty"
	emptyPayload.Payload = nil
	emptyPayload.PayloadRef = testDigest
	result, retained, err = router.RouteAndSample(ctx, emptyPayload, reservoir)
	must(t, err)
	if result.Matched || !retained {
		t.Fatalf("empty-payload unmatched RouteAndSample = matched:%v retained:%v, want false,true", result.Matched, retained)
	}
	_, seen, _, err = reservoir.ListSamples(ctx, "global", 0)
	must(t, err)
	if seen != 2 {
		t.Fatalf("empty-payload wild event seen=%d, want 2", seen)
	}

	result, retained, err = router.RouteAndSample(ctx, wildEvent, nil)
	must(t, err)
	if result.Matched || retained {
		t.Fatalf("nil reservoir RouteAndSample = matched:%v retained:%v, want false,false", result.Matched, retained)
	}
}

func testHotUpdateAndRollback(t *testing.T) {
	ctx := t.Context()
	startErr := errors.New("physical start failed")
	host := newFakeCollectorHost("fake")
	host.failNextStart(startErr)
	coalescer := thalamus.NewVirtualSensorCoalescer(host)
	spec := subscribeSpec("rollback-sub", `{"repo":"a"}`)
	recorder := newSinkRecorder(nil)
	err := coalescer.Start(ctx, spec, recorder.sink)
	if !errors.Is(err, startErr) {
		t.Fatalf("failed physical Start error = %v, want start failure", err)
	}
	if host.startCount() != 1 || host.activeCount() != 0 {
		t.Fatalf("failed Start left host state: starts=%d active=%d", host.startCount(), host.activeCount())
	}
	must(t, coalescer.Start(ctx, spec, recorder.sink))
	if host.startCount() != 2 || host.activeCount() != 1 {
		t.Fatalf("retry after failed Start: starts=%d active=%d", host.startCount(), host.activeCount())
	}
	must(t, coalescer.Stop(ctx, spec.ID))
	if host.stopCount() != 1 || host.activeCount() != 0 {
		t.Fatalf("Stop after retry: stops=%d active=%d", host.stopCount(), host.activeCount())
	}
	must(t, coalescer.Close(ctx))

	syncEvent := protocol.EventEnvelope{
		EventID:      "sync-start-event",
		RootEventIDs: []string{"sync-start-event"},
		SignalType:   "issue",
		SignalName:   "issue.opened",
		ResourceKey:  "repo/a",
		ObservedAt:   testEpoch(),
		Payload:      []byte("emitted during physical Start"),
	}
	syncHost := newSynchronousStartHost("sync", syncEvent, false)
	syncCoalescer := thalamus.NewVirtualSensorCoalescer(syncHost)
	syncSpec := subscribeSpec("sync-start-sub", `{"repo":"a"}`)
	syncRecorder := newSinkRecorder(nil)
	must(t, syncCoalescer.Start(ctx, syncSpec, syncRecorder.sink))
	if got := syncRecorder.eventCount(syncEvent.EventID); got != 1 {
		t.Fatalf("event emitted during synchronous physical Start delivered %d times, want 1", got)
	}
	if got := syncHost.startCount(); got != 1 {
		t.Fatalf("synchronous physical Start calls = %d, want 1", got)
	}
	must(t, syncCoalescer.Close(ctx))

	retryHost := newSynchronousStartHost("sync-retry", syncEvent, true)
	retryCoalescer := thalamus.NewVirtualSensorCoalescer(retryHost)
	retrySpec := subscribeSpec("sync-retry-sub", `{"repo":"a"}`)
	failedRecorder := newSinkRecorder(nil)
	err = retryCoalescer.Start(ctx, retrySpec, failedRecorder.sink)
	if !errors.Is(err, errSynchronousStart) {
		t.Fatalf("failing synchronous Start error = %v, want %v", err, errSynchronousStart)
	}
	if got := failedRecorder.eventCount(syncEvent.EventID); got != 0 {
		t.Fatalf("failed synchronous Start delivered %d events, want 0", got)
	}
	retryRecorder := newSinkRecorder(nil)
	must(t, retryCoalescer.Start(ctx, retrySpec, retryRecorder.sink))
	if got := retryHost.startCount(); got != 2 {
		t.Fatalf("retry after failed synchronous Start = %d physical starts, want 2", got)
	}
	if got := retryRecorder.eventCount(syncEvent.EventID); got != 1 {
		t.Fatalf("retry subscriber received %d events, want 1", got)
	}
	if got := failedRecorder.eventCount(syncEvent.EventID); got != 0 {
		t.Fatalf("stale failed subscriber received %d events, want 0", got)
	}
	must(t, retryCoalescer.Close(ctx))

	router := thalamus.NewHybridRouter()
	if err := router.RegisterUnit("", store.UnitStatusActive, nil); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("blank unit ID error = %v, want ErrInvalidArgument", err)
	}
	if err := router.RegisterUnit("u", store.UnitStatusResolved, nil); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("terminal RegisterUnit error = %v, want ErrInvalidArgument", err)
	}
	if err := router.RegisterUnit("u", store.UnitStatusActive, []thalamus.RouteRule{{SignalType: " "}}); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("blank signal type error = %v, want ErrInvalidArgument", err)
	}

	must(t, router.RegisterUnit("u-hot", store.UnitStatusActive, []thalamus.RouteRule{{
		SignalType:  "sig",
		ResourceKey: "res-1",
		Keyword:     "OLD",
	}}))
	oldEvent := protocol.EventEnvelope{SignalType: "sig", ResourceKey: "res-1", Payload: []byte("old payload")}
	assertRouteResult(t, router.Route(oldEvent), []string{"u-hot"}, []string{}, true)

	if err := router.RegisterUnit("u-hot", store.UnitStatusDormant, []thalamus.RouteRule{{SignalType: ""}}); err == nil {
		t.Fatal("invalid hot re-registration succeeded")
	}
	assertRouteResult(t, router.Route(oldEvent), []string{"u-hot"}, []string{}, true)

	must(t, router.RegisterUnit("u-hot", store.UnitStatusDormant, []thalamus.RouteRule{{
		SignalType: "sig",
		Keyword:    "NEW",
	}}))
	assertRouteResult(t, router.Route(oldEvent), []string{}, []string{}, false)
	newEvent := protocol.EventEnvelope{SignalType: "sig", ResourceKey: "res-other", Payload: []byte("new payload")}
	assertRouteResult(t, router.Route(newEvent), []string{}, []string{"u-hot"}, true)

	router.SetUnitStatus("u-hot", store.UnitStatusActive)
	assertRouteResult(t, router.Route(newEvent), []string{"u-hot"}, []string{}, true)

	router.SetUnitStatus("u-hot", store.UnitStatusResolved)
	assertRouteResult(t, router.Route(newEvent), []string{}, []string{}, false)
	router.SetUnitStatus("u-hot", store.UnitStatusActive)
	assertRouteResult(t, router.Route(newEvent), []string{}, []string{}, false)

	must(t, router.RegisterUnit("u-both", store.UnitStatusActive, []thalamus.RouteRule{
		{SignalType: "sig", ResourceKey: "shared"},
		{SignalType: "sig", ResourceKey: ""},
	}))
	shared := protocol.EventEnvelope{SignalType: "sig", ResourceKey: "shared", Payload: []byte("x")}
	assertRouteResult(t, router.Route(shared), []string{"u-both"}, []string{}, true)
	router.SetUnitStatus("u-both", store.UnitStatusArchived)
	assertRouteResult(t, router.Route(shared), []string{}, []string{}, false)
	assertRouteResult(t, router.Route(protocol.EventEnvelope{SignalType: "sig", ResourceKey: "other", Payload: []byte("x")}), []string{}, []string{}, false)

	must(t, router.RegisterUnit("u-new", store.UnitStatusActive, []thalamus.RouteRule{{SignalType: "sig", ResourceKey: "shared"}}))
	assertRouteResult(t, router.Route(shared), []string{"u-new"}, []string{}, true)
	router.UnregisterUnit("u-new")
	assertRouteResult(t, router.Route(shared), []string{}, []string{}, false)
	router.UnregisterUnit("missing")
	router.UnregisterUnit("")
}

func testConcurrencyAndImports(t *testing.T) {
	ctx := t.Context()
	host := newFakeCollectorHost("fake")
	coalescer := thalamus.NewVirtualSensorCoalescer(host)
	const firstWave = 40
	var startWG sync.WaitGroup
	startErrs := make(chan error, firstWave)
	for i := 0; i < firstWave; i++ {
		startWG.Add(1)
		go func(i int) {
			defer startWG.Done()
			spec := subscribeSpec(fmt.Sprintf("wave1-%02d", i), `{"repo":"a"}`)
			if err := coalescer.Start(ctx, spec, newSinkRecorder(nil).sink); err != nil {
				startErrs <- err
			}
		}(i)
	}
	startWG.Wait()
	close(startErrs)
	for err := range startErrs {
		t.Fatalf("concurrent Start: %v", err)
	}
	if host.startCount() != 1 {
		t.Fatalf("concurrent equivalent Starts = %d physical starts, want 1", host.startCount())
	}
	physicalID := host.firstStart(t).ID

	ev := protocol.EventEnvelope{EventID: "concurrent-event", SignalType: "issue", ResourceKey: "repo/a", ObservedAt: testEpoch()}
	var opWG sync.WaitGroup
	opErrs := make(chan error, 64)
	for i := 0; i < 20; i++ {
		opWG.Add(3)
		go func(i int) {
			defer opWG.Done()
			if err := coalescer.Stop(ctx, fmt.Sprintf("wave1-%02d", i)); err != nil {
				opErrs <- fmt.Errorf("stop %d: %w", i, err)
			}
		}(i)
		go func(i int) {
			defer opWG.Done()
			spec := subscribeSpec(fmt.Sprintf("wave2-%02d", i), `{"repo":"a"}`)
			if err := coalescer.Start(ctx, spec, newSinkRecorder(nil).sink); err != nil {
				opErrs <- fmt.Errorf("start %d: %w", i, err)
			}
		}(i)
		go func() {
			defer opWG.Done()
			if err := host.emit(ctx, physicalID, ev); err != nil {
				opErrs <- fmt.Errorf("emit: %w", err)
			}
		}()
	}
	opWG.Wait()
	close(opErrs)
	for err := range opErrs {
		t.Fatalf("concurrent coalescer operation: %v", err)
	}
	must(t, coalescer.Close(ctx))
	if host.stopCount() != 1 || host.activeCount() != 0 || host.closeCallCount() != 1 {
		t.Fatalf("Close cleanup: stops=%d active=%d closeCalls=%d", host.stopCount(), host.activeCount(), host.closeCallCount())
	}

	router := thalamus.NewHybridRouter()
	var routeWG sync.WaitGroup
	routeErrs := make(chan error, 60)
	for i := 0; i < 60; i++ {
		routeWG.Add(2)
		go func(i int) {
			defer routeWG.Done()
			unitID := fmt.Sprintf("race-%02d", i)
			status := store.UnitStatusActive
			if i%2 == 0 {
				status = store.UnitStatusDormant
			}
			rules := []thalamus.RouteRule{{SignalType: "race", ResourceKey: fmt.Sprintf("key-%02d", i)}}
			if err := router.RegisterUnit(unitID, status, rules); err != nil {
				routeErrs <- err
				return
			}
			router.SetUnitStatus(unitID, store.UnitStatusDormant)
			router.SetUnitStatus(unitID, store.UnitStatusActive)
			router.UnregisterUnit(unitID)
		}(i)
		go func(i int) {
			defer routeWG.Done()
			for j := 0; j < 20; j++ {
				router.Route(protocol.EventEnvelope{
					SignalType:  "race",
					ResourceKey: fmt.Sprintf("key-%02d", i),
					Payload:     []byte("payload"),
				})
			}
		}(i)
	}
	routeWG.Wait()
	close(routeErrs)
	for err := range routeErrs {
		t.Fatalf("concurrent router operation: %v", err)
	}
	if result := router.Route(protocol.EventEnvelope{SignalType: "race", ResourceKey: "key-00", Payload: []byte("payload")}); result.Matched {
		t.Fatalf("router retained unit after concurrent unregister: %+v", result)
	}
	testForbiddenImports(t)
}

func testForbiddenImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	must(t, err)
	inspected := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		inspected++
		file, err := parser.ParseFile(token.NewFileSet(), entry.Name(), nil, parser.ImportsOnly)
		must(t, err)
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			must(t, err)
			if forbiddenImport(importPath) {
				t.Errorf("%s imports forbidden package %q", entry.Name(), importPath)
			}
		}
	}
	if inspected == 0 {
		t.Fatal("no production files inspected")
	}
}

func forbiddenImport(importPath string) bool {
	if importPath == "database/sql" || importPath == "modernc.org/sqlite" || strings.HasPrefix(importPath, "modernc.org/sqlite/") {
		return true
	}
	if strings.Contains(importPath, "/internal/authz") {
		return true
	}
	for _, segment := range strings.Split(importPath, "/") {
		if segment == "nib" {
			return true
		}
	}
	return false
}

func BenchmarkThalamusRouter_10kDormant(b *testing.B) {
	router, ev := buildMixedRouter(b)
	if result := router.Route(ev); !result.Matched {
		b.Fatal("benchmark route did not match")
	}
	b.ReportAllocs()
	b.ResetTimer()
	var matched bool
	for i := 0; i < b.N; i++ {
		matched = router.Route(ev).Matched
	}
	b.StopTimer()
	if !matched {
		b.Fatal("benchmark warm route did not match")
	}
}

func assertRouteResult(t *testing.T, got thalamus.RouteResult, active, dormant []string, matched bool) {
	t.Helper()
	if got.Matched != matched {
		t.Fatalf("Matched = %v, want %v (result=%+v)", got.Matched, matched, got)
	}
	if !slices.Equal(got.ActiveUnitIDs, active) {
		t.Fatalf("ActiveUnitIDs = %v, want %v", got.ActiveUnitIDs, active)
	}
	if !slices.Equal(got.WakeDormantUnitIDs, dormant) {
		t.Fatalf("WakeDormantUnitIDs = %v, want %v", got.WakeDormantUnitIDs, dormant)
	}
}

type sinkRecorder struct {
	mu   sync.Mutex
	seen map[string]int
	err  error
}

var errSynchronousStart = errors.New("sync host: start failed")

type synchronousStartHost struct {
	mu        sync.Mutex
	kind      string
	event     protocol.EventEnvelope
	failFirst bool
	starts    int
}

func newSynchronousStartHost(kind string, event protocol.EventEnvelope, failFirst bool) *synchronousStartHost {
	return &synchronousStartHost{kind: kind, event: event, failFirst: failFirst}
}

func (h *synchronousStartHost) Kind() string {
	return h.kind
}

func (h *synchronousStartHost) Start(ctx context.Context, _ spi.CollectorSpec, sink spi.EventSink) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	h.mu.Lock()
	h.starts++
	shouldFail := h.failFirst && h.starts == 1
	event := h.event
	h.mu.Unlock()
	if shouldFail {
		return errSynchronousStart
	}
	return sink(ctx, event)
}

func (h *synchronousStartHost) Stop(_ context.Context, _ string) error {
	return nil
}

func (h *synchronousStartHost) startCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.starts
}

func newSinkRecorder(err error) *sinkRecorder {
	return &sinkRecorder{seen: make(map[string]int), err: err}
}

func (r *sinkRecorder) sink(_ context.Context, ev protocol.EventEnvelope) error {
	r.mu.Lock()
	r.seen[ev.EventID]++
	r.mu.Unlock()
	return r.err
}

func (r *sinkRecorder) eventCount(eventID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seen[eventID]
}

type fakeCollectorHost struct {
	mu             sync.Mutex
	kind           string
	starts         []spi.CollectorSpec
	stops          []string
	sinks          map[string]spi.EventSink
	failStartCount int
	failStartErr   error
	closeCalls     int
}

func newFakeCollectorHost(kind string) *fakeCollectorHost {
	return &fakeCollectorHost{kind: kind, sinks: make(map[string]spi.EventSink)}
}

func (h *fakeCollectorHost) Kind() string {
	return h.kind
}

func (h *fakeCollectorHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.starts = append(h.starts, spec)
	if h.failStartCount > 0 {
		h.failStartCount--
		if h.failStartErr != nil {
			return h.failStartErr
		}
		return errors.New("fake: start failed")
	}
	if _, exists := h.sinks[spec.ID]; exists {
		return errors.New("fake: collector already running")
	}
	h.sinks[spec.ID] = sink
	return nil
}

func (h *fakeCollectorHost) Stop(ctx context.Context, collectorID string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stops = append(h.stops, collectorID)
	if _, exists := h.sinks[collectorID]; !exists {
		return errors.New("fake: collector not found")
	}
	delete(h.sinks, collectorID)
	return nil
}

func (h *fakeCollectorHost) Close(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closeCalls++
	return nil
}

func (h *fakeCollectorHost) failNextStart(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failStartCount++
	h.failStartErr = err
}

func (h *fakeCollectorHost) emit(ctx context.Context, collectorID string, ev protocol.EventEnvelope) error {
	h.mu.Lock()
	sink := h.sinks[collectorID]
	h.mu.Unlock()
	if sink == nil {
		return errors.New("fake: collector sink not found")
	}
	return sink(ctx, ev)
}

func (h *fakeCollectorHost) firstStart(t *testing.T) spi.CollectorSpec {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.starts) == 0 {
		t.Fatal("no physical collector starts recorded")
	}
	return h.starts[0]
}

func (h *fakeCollectorHost) startCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.starts)
}

func (h *fakeCollectorHost) stopCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.stops)
}

func (h *fakeCollectorHost) activeCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sinks)
}

func (h *fakeCollectorHost) closeCallCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closeCalls
}

func subscribeSpec(id, config string) spi.CollectorSpec {
	return spi.CollectorSpec{
		ID:           id,
		Provider:     "github",
		SignalType:   "issue",
		Execution:    spi.ExecutionPureNetworkIO,
		Guarantee:    spi.DeliveryEvent,
		PollInterval: 15 * time.Second,
		ConfigJSON:   []byte(config),
	}
}

func must(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

func testEpoch() time.Time {
	return time.Date(2026, time.February, 3, 4, 5, 6, 0, time.UTC)
}

var testDigest = "sha256:" + strings.Repeat("a", 64)
