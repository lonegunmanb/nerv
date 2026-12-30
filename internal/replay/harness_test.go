package replay_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

const (
	replayKey      = "order-订单-42"
	shipmentGate   = "gate.shipment"
	shipmentTimer  = "timeout.followup"
	shipmentAction = "reflex.fixture_notice.carrier_exception"
	slaTimer       = "timeout.sla"
	slaAction      = "reflex.fixture_notice.alert"
	mergeAction    = "reflex.fixture_merge.merge"
)

func TestReplayHarness_Adversarial(t *testing.T) {
	// Probe 1: Permutations and Timeout interleave collector turns, timer generations, and action wakes.
	// Probe 2: RunnerScripts and RevokeAndRetire collide runner script keys and timer/resource namespaces.
	// Probe 3: Timeout and CASAndRecovery use independent effect counts and positive controls.
	// Probe 4: CASAndRecovery, RevokeAndRetire, and ClaimCheck cover loss, revocation, and tampered data.
	// Probe 5: Permutations, ClaimCheck, and StreamErrors traverse HCL compilation and the JSONL boundary.
	t.Run("Permutations", testReplayPermutations)
	t.Run("ShipmentTimerCancellation", testShipmentCancellation)
	t.Run("Timeout", testReplayTimeout)
	t.Run("SimultaneousTimeoutDeadlines", testReplaySimultaneousTimeoutDeadlines)
	t.Run("LogicalClock", testReplayLogicalClock)
	t.Run("EventDrivenDeadline", testReplayEventDrivenDeadline)
	t.Run("OperationFanout", testReplayOperationFanout)
	t.Run("CanonicalActionOrder", testReplayCanonicalActionOrder)
	t.Run("CASAndRecovery", testReplayCASAndRecovery)
	t.Run("ReconcileDeadline", testReplayReconcileDeadline)
	t.Run("CustomRunnerForwarding", testReplayCustomRunnerForwarding)
	t.Run("RevokePendingReflex", testReplayRevokePendingReflex)
	t.Run("Unchanged", testReplayUnchanged)
	t.Run("RevokeAndRetire", testReplayRevokeAndRetire)
	t.Run("ExternalRetirement", testReplayExternalRetirement)
	t.Run("ClaimCheck", testReplayClaimCheck)
	t.Run("StreamErrors", testReplayStreamErrors)
	t.Run("RunnerScripts", testReplayRunnerScripts)
	t.Run("EmptyReportAndDrainLimit", testReplayEmptyAndLimit)
}

func replayPlan(t *testing.T, source string, schemas ...lang.BlockSchema) *lang.CompiledPlan {
	t.Helper()
	dir := t.TempDir()
	reg := lang.NewSchemaRegistry()
	for _, schema := range schemas {
		if err := reg.Register(schema); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "replay.nerv.hcl"), []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	// Allow the offload fixture through compilation so the replay runtime must reject it itself.
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{NibEnabled: true})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile replay fixture: plan=%v diags=%s err=%v", plan, diags, err)
	}
	if _, err := replay.NewExprEvaluator(plan); err != nil {
		t.Fatalf("prepare fixture expressions: %v", err)
	}
	return plan
}

func replaySignal(typ string, outputs map[string]cty.Type) lang.BlockSchema {
	return lang.BlockSchema{Kind: lang.KindSignal, Provider: "fixture", TypeName: typ, Execution: spi.ExecutionPureNetworkIO, Outputs: outputs}
}

func replayReflex(typ string, mode spi.IdempotencyClass, exec spi.ExecutionClass, attrs map[string]cty.Type) lang.BlockSchema {
	fields := make(map[string]lang.AttrSchema, len(attrs))
	for name, typ := range attrs {
		fields[name] = lang.AttrSchema{Name: name, Type: typ, Required: true}
	}
	return lang.BlockSchema{Kind: lang.KindReflex, Provider: "fixture", TypeName: typ, Idempotency: mode, Execution: exec, Attributes: fields}
}

func replayEpoch() time.Time { return time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC) }

func replayEvent(id, typ, name, key string, observed time.Duration, payload string) replay.StreamRecord {
	return replay.StreamRecord{Kind: replay.RecordEvent, Event: &protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: typ, SignalName: name,
		ResourceKey: key, ObservedAt: replayEpoch().Add(observed), Payload: []byte(payload),
	}}
}

func replayTick(d time.Duration) replay.StreamRecord {
	return replay.StreamRecord{Kind: replay.RecordTick, AdvanceMS: d.Milliseconds()}
}

func replayAbsoluteTick(at, advance time.Duration) replay.StreamRecord {
	rec := replayTick(advance)
	rec.LogicalNow = ptr(replayEpoch().Add(at))
	return rec
}

func replayJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func replayWire(t *testing.T, input []replay.StreamRecord) string {
	t.Helper()
	var out strings.Builder
	for _, rec := range input {
		if rec.Event != nil {
			if err := rec.Event.Validate(); err != nil {
				t.Fatalf("invalid fixture event %q: %v", rec.Event.EventID, err)
			}
		}
		out.Write(replayJSON(t, rec))
		out.WriteByte('\n')
	}
	return out.String()
}

func runReplayFixture(t *testing.T, ctx context.Context, cfg replay.ReplayConfig, input []replay.StreamRecord, wire string) (replay.ReplayReport, error) {
	t.Helper()
	records, err := replay.LoadStream(strings.NewReader(wire))
	if err != nil {
		t.Fatalf("valid stream: %v", err)
	}
	harness, err := replay.NewReplayHarness(cfg)
	if err != nil || harness == nil {
		t.Fatalf("construct replay harness: %v", err)
	}
	return harness.Run(ctx, records)
}

func runReplay(t *testing.T, cfg replay.ReplayConfig, input ...replay.StreamRecord) (replay.ReplayReport, error) {
	t.Helper()
	return runReplayFixture(t, t.Context(), cfg, input, replayWire(t, input))
}

const shipmentHCL = `
signal "fixture_delay" "in" {}
signal "fixture_reship" "in" {}
signal "fixture_carrier" "in" {}
signal "fixture_receipt" "in" {}
gate "shipment" {
 key_by = string
 on "delay" {
  from = signal.fixture_delay.in
  key = self.event.id
 }
 on "reship" {
  from = signal.fixture_reship.in
  key = self.event.id
 }
 on "carrier" {
  from = signal.fixture_carrier.in
  key = self.event.id
 }
 on "receipt" {
  from = signal.fixture_receipt.in
  key = self.event.id
 }
 merge {
  delay_at = max_time(on.delay.occurred_at)
  reship_at = max_time(on.reship.occurred_at)
  waybill_at = max_time(on.carrier.occurred_at)
  receipt_at = max_time(on.receipt.occurred_at)
  carrier_status = latest_by_revision(on.carrier.status_seq, on.carrier.status)
  evidence = set_union(on.delay.ref, on.reship.ref, on.carrier.ref, on.receipt.ref)
 }
 derived {
  latest_incident_at = max_time(delay_at, reship_at)
  is_open = latest_incident_at != null && (receipt_at == null || receipt_at < latest_incident_at)
  has_reship_waybill = reship_at != null && waybill_at != null && waybill_at >= reship_at
  awaiting_waybill = is_open && reship_at != null && !has_reship_waybill
  transit_blocked = is_open && carrier_status == "exception"
  resolved = latest_incident_at != null && receipt_at != null && receipt_at >= latest_incident_at
 }
 gc {
  when = resolved
  idle_for = "30d"
 }
}
timeout "followup" {
 while = gate.shipment.awaiting_waybill
 after = "24h"
 repeat_every = "12h"
}
reflex "fixture_notice" "chase_waybill" {
 on = timeout.followup.expired
 subject = self.key
 require {
  condition = gate.shipment.awaiting_waybill
  unchanged = [gate.shipment.waybill_at, gate.shipment.receipt_at]
 }
}
reflex "fixture_notice" "carrier_exception" {
 on = rising(gate.shipment.transit_blocked)
 subject = self.key
 require {
  condition = gate.shipment.transit_blocked
  unchanged = [gate.shipment.carrier_status]
 }
}
`

func shipmentFixture(t *testing.T) (replay.ReplayConfig, []replay.StreamRecord) {
	t.Helper()
	fields := map[string]cty.Type{"id": cty.String, "ref": cty.String, "occurred_at": cty.String, "status_seq": cty.Number, "status": cty.String}
	plan := replayPlan(t, shipmentHCL, replaySignal("fixture_delay", fields), replaySignal("fixture_reship", fields),
		replaySignal("fixture_carrier", fields), replaySignal("fixture_receipt", fields),
		replayReflex("fixture_notice", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO, map[string]cty.Type{"subject": cty.String}))
	return replay.ReplayConfig{Plan: plan, StartAt: replayEpoch()}, []replay.StreamRecord{
		shipmentEvent("delay", "delay", 3*time.Minute, 9*time.Minute, 0, ""),
		shipmentEvent("reship", "reship", 4*time.Minute, 6*time.Minute, 0, ""),
		shipmentEvent("carrier", "carrier", 2*time.Minute, 8*time.Minute, 7, "exception"),
		shipmentEvent("receipt", "receipt", time.Minute, 7*time.Minute, 0, ""),
	}
}

func shipmentEvent(id, name string, business, observed time.Duration, rev int, status string) replay.StreamRecord {
	occurred := replayEpoch().Add(business)
	body := fmt.Sprintf(`{"id":%q,"ref":%q,"occurred_at":%q,"status_seq":%d,"status":%q}`, replayKey, id, occurred.Format(time.RFC3339), rev, status)
	rec := replayEvent(id, "fixture_"+name, "in", replayKey, observed, body)
	rec.Event.OccurredAt = &occurred
	return rec
}

func testReplayPermutations(t *testing.T) {
	cfg, input := shipmentFixture(t)
	type permutation struct {
		records []replay.StreamRecord
		wire    string
	}
	var matrix []permutation
	var visit func(int)
	visit = func(i int) {
		if i == len(input) {
			records := slices.Clone(input)
			matrix = append(matrix, permutation{records, replayWire(t, records)})
			return
		}
		for j := i; j < len(input); j++ {
			input[i], input[j] = input[j], input[i]
			visit(i + 1)
			input[i], input[j] = input[j], input[i]
		}
	}
	visit(0)
	if len(matrix) != 24 {
		t.Fatalf("permutation count: %d", len(matrix))
	}
	reports, errs := make([]replay.ReplayReport, len(matrix)), make([]error, len(matrix))
	budget := replayPermutationBudget()
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	for i, perm := range matrix {
		reports[i], errs[i] = runReplayFixture(t, ctx, cfg, perm.records, perm.wire)
	}
	deadlineErr := ctx.Err()
	cancel()
	if deadlineErr != nil {
		t.Fatalf("all 24 replays must finish within %s: %v", budget, deadlineErr)
	}
	want := replayJSON(t, reports[0])
	for i, report := range reports {
		if errs[i] != nil {
			t.Fatalf("permutation %d: %v", i, errs[i])
		}
		if got := replayJSON(t, report); !bytes.Equal(got, want) {
			t.Fatalf("permutation %d:\n got %s\nwant %s", i, got, want)
		}
	}
	checkShipmentReport(t, cfg.Plan.PlanRevision, reports[0])
}

func replayPermutationBudget() time.Duration {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				return time.Second
			}
		}
	}
	return 100 * time.Millisecond
}

func checkShipmentReport(t *testing.T, revision string, got replay.ReplayReport) {
	t.Helper()
	gate := got.GateStates[shipmentGate][replayKey]
	if got.PlanRevision != revision || got.EventsProcessed != 4 || got.UnitStatus != replay.UnitActive || got.TicksProcessed != 0 ||
		gate.Pins["is_open"] != gatedomain.TriTrue || gate.Pins["resolved"] != gatedomain.TriFalse || gate.ResolvedAt != nil ||
		gate.Pins["awaiting_waybill"] != gatedomain.TriTrue || gate.Pins["transit_blocked"] != gatedomain.TriTrue ||
		gate.Conflict || !slices.Equal(gate.Slots["evidence"].SetVal, []string{"carrier", "delay", "receipt", "reship"}) ||
		got.TimeoutPhases[shipmentTimer][replayKey] != timeoutdomain.PhaseArmed || got.ReflexPhases[shipmentAction][replayKey] != reflexdomain.PhaseSucceeded || len(got.Actions) != 1 {
		t.Fatalf("invalid converged report: %+v", got)
	}
	for slot, offset := range map[string]time.Duration{"delay_at": 3 * time.Minute, "reship_at": 4 * time.Minute, "waybill_at": 2 * time.Minute, "receipt_at": time.Minute} {
		assertReplayTimeSlot(t, gate, slot, replayEpoch().Add(offset))
	}
	assertCarrierException(t, gate)
	a := got.Actions[0]
	digest, err := hex.DecodeString(a.OperationID)
	if err != nil || len(digest) != sha256.Size || a.RemoteRef != "fake:"+a.OperationID || a.IsReconcile || a.Status != spi.ActionStatusSucceeded || a.Attempt != 1 {
		t.Fatalf("missing deterministic action identity or receipt: %+v", a)
	}
	var payload map[string]string
	if err := json.Unmarshal(a.PayloadJSON, &payload); err != nil || payload["subject"] != replayKey {
		t.Fatalf("action payload = %s (%v)", a.PayloadJSON, err)
	}
}

func assertReplayTimeSlot(t *testing.T, gate gatedomain.GateState, slot string, want time.Time) {
	t.Helper()
	if got := gate.Slots[slot].TimeVal; got == nil || !got.Equal(want) {
		t.Fatalf("slot %s = %v; want %s", slot, got, want)
	}
}

func assertCarrierException(t *testing.T, gate gatedomain.GateState) {
	t.Helper()
	if carrier := gate.Slots["carrier_status"]; !carrier.HasRev || carrier.Rev != 7 || string(carrier.ValueJSON) != `"exception"` {
		t.Fatalf("wrong carrier revision or status: %+v", carrier)
	}
}

func testShipmentCancellation(t *testing.T) {
	cfg, input := shipmentFixture(t)
	for _, tc := range []struct {
		name, slot string
		update     replay.StreamRecord
		resolved   bool
	}{
		{"LaterWaybill", "waybill_at", shipmentEvent("new-waybill", "carrier", 5*time.Minute, 10*time.Minute, 6, "in_transit"), false},
		{"LaterReceipt", "receipt_at", shipmentEvent("new-receipt", "receipt", 5*time.Minute, 10*time.Minute, 0, ""), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newReplaySpy()
			conf := cfg
			conf.Runner = spy
			// Reship armed the timer at logical T+9m, despite its older observation.
			stream := append(slices.Clone(input), tc.update, replayAbsoluteTick(24*time.Hour+9*time.Minute, 0))
			report, err := runReplay(t, conf, stream...)
			gate := report.GateStates[shipmentGate][replayKey]
			open, resolved := gatedomain.TriTrue, gatedomain.TriFalse
			if tc.resolved {
				open, resolved = gatedomain.TriFalse, gatedomain.TriTrue
			}
			writes, reads := spy.calls()
			if err != nil || gate.Pins["is_open"] != open || gate.Pins["resolved"] != resolved || gate.Pins["transit_blocked"] != open ||
				gate.Pins["awaiting_waybill"] != gatedomain.TriFalse || report.TimeoutPhases[shipmentTimer][replayKey] != timeoutdomain.PhaseIdle ||
				len(report.Actions) != 1 || len(writes) != 1 || len(reads) != 0 || report.ReflexPhases[shipmentAction][replayKey] != reflexdomain.PhaseSucceeded {
				t.Fatalf("valid business update must cancel the waybill timer: report=%+v writes=%v reads=%v err=%v", report, writes, reads, err)
			}
			assertReplayTimeSlot(t, gate, tc.slot, replayEpoch().Add(5*time.Minute))
			assertCarrierException(t, gate)
		})
	}
}

const slaHCL = `
signal "fixture_status" "run" {}
gate "run" {
 key_by = string
 on "status" {
  from = signal.fixture_status.run
  key = self.event.id
 }
 merge {
  status = latest_by_revision(on.status.rev, on.status.status)
 }
 derived {
  active = status == "started"
 }
}
timeout "sla" {
 while = gate.run.active
 after = "30m"
 %s
}
reflex "fixture_notice" "alert" {
 on = timeout.sla.expired
 subject = self.key
 require {
  condition = gate.run.active
 }
}
`

const receiptGateHCL = `
gate "receipt" {
 key_by = string
 on "alert" {
  from = reflex.fixture_notice.alert.succeeded
  key = self.key
 }
 merge {
  last_alert = max_time(on.alert.observed_at)
 }
 derived {
  confirmed = last_alert != null
 }
}
`

func slaPlan(t *testing.T, source string) *lang.CompiledPlan {
	t.Helper()
	status := replaySignal("fixture_status", map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String})
	notice := replayReflex("fixture_notice", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO, map[string]cty.Type{"subject": cty.String})
	notice.Outputs = map[string]cty.Type{"observed_at": cty.String}
	return replayPlan(t, source, status, notice)
}

func slaEvent(id, key, status string, rev int, observed time.Duration) replay.StreamRecord {
	return replayEvent(id, "fixture_status", "run", key, observed, fmt.Sprintf(`{"id":%q,"rev":%d,"status":%q}`, key, rev, status))
}

func testReplayTimeout(t *testing.T) {
	t.Run("Oscillation", func(t *testing.T) {
		plan := slaPlan(t, fmt.Sprintf(slaHCL, ""))
		start := slaEvent("start", replayKey, "started", 1, 0)
		end := slaEvent("terminal", replayKey, "terminal", 2, 10*time.Minute)
		restart := slaEvent("restart", replayKey, "started", 3, 20*time.Minute)
		early := []replay.StreamRecord{start, replayTick(10 * time.Minute)}
		rearmed := []replay.StreamRecord{start, early[1], end, restart, replayTick(10 * time.Minute)}
		for _, tc := range []struct {
			name    string
			stream  []replay.StreamRecord
			phase   timeoutdomain.TimeoutPhase
			actions int
		}{
			{"BeforeDeadline", early, timeoutdomain.PhaseArmed, 0},
			{"Disarmed", []replay.StreamRecord{start, early[1], end, replayTick(time.Hour)}, timeoutdomain.PhaseIdle, 0},
			{"PriorGenerationDeadline", rearmed, timeoutdomain.PhaseArmed, 0},
			{"NewGenerationDeadline", append(slices.Clone(rearmed), replayTick(20*time.Minute)), timeoutdomain.PhaseExpired, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spy := newReplaySpy()
				report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, tc.stream...)
				assertAlarmReport(t, report, err, spy, tc.phase, tc.actions)
			})
		}
	})
	t.Run("RepeatEvery", testReplayRepeat)
}

func testReplaySimultaneousTimeoutDeadlines(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, ""))
	spy := newReplaySpy()
	startA := slaEvent("start-A", "A", "started", 1, 0)
	startB := slaEvent("start-B", "B", "started", 1, 0)
	report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy},
		startA, startB, replayTick(30*time.Minute), replayAbsoluteTick(30*time.Minute, 0))
	if err != nil {
		t.Fatalf("simultaneous timeout replay: %v", err)
	}
	for _, key := range []string{"A", "B"} {
		if got := report.TimeoutPhases[slaTimer][key]; got != timeoutdomain.PhaseExpired {
			t.Fatalf("timeout phase for %s = %q; want %q", key, got, timeoutdomain.PhaseExpired)
		}
		if got := report.ReflexPhases[slaAction][key]; got != reflexdomain.PhaseSucceeded {
			t.Fatalf("reflex phase for %s = %q; want %q", key, got, reflexdomain.PhaseSucceeded)
		}
	}
	writes, reads := spy.calls()
	if len(writes) != 2 || len(reads) != 0 || len(report.Actions) != 2 {
		t.Fatalf("want exactly two timeout actions after deadline and drain: writes=%+v reads=%+v actions=%+v", writes, reads, report.Actions)
	}
	seen := make(map[string]string, 2)
	for _, action := range report.Actions {
		var payload map[string]string
		if action.IsReconcile || action.Status != spi.ActionStatusSucceeded || json.Unmarshal(action.PayloadJSON, &payload) != nil {
			t.Fatalf("invalid timeout action: %+v", action)
		}
		subject := payload["subject"]
		if subject != "A" && subject != "B" {
			t.Fatalf("unexpected timeout action subject %q: %+v", subject, action)
		}
		if prior, duplicate := seen[subject]; duplicate {
			t.Fatalf("timeout action for %s fired more than once: %q and %q", subject, prior, action.OperationID)
		}
		seen[subject] = action.OperationID
	}
	if len(seen) != 2 {
		t.Fatalf("both timeout actions must be recorded once: %+v", report.Actions)
	}
	assertCanonicalActionOrder(t, report.Actions)
}

func testReplayRepeat(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, `repeat_every = "12h"`)+receiptGateHCL)
	records := []replay.StreamRecord{slaEvent("start", replayKey, "started", 1, 0), replayTick(31 * time.Minute), replayTick(time.Hour), replayTick(11*time.Hour - time.Millisecond), replayTick(time.Millisecond)}
	for _, tc := range []struct {
		name       string
		n, actions int
		receipt    time.Duration
	}{
		{"FirstAlarm", 2, 1, 31 * time.Minute},
		{"NoEarlyRepeat", 3, 1, 31 * time.Minute},
		{"OneMillisecondBeforeRepeat", 4, 1, 31 * time.Minute},
		{"ExactRepeatDeadline", 5, 2, 12*time.Hour + 31*time.Minute},
		{"FullTwelveHourAdvance", 4, 2, 13*time.Hour + 31*time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := slices.Clone(records[:tc.n])
			if tc.name == "FullTwelveHourAdvance" {
				input[3] = replayTick(12 * time.Hour)
			}
			spy := newReplaySpy()
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, input...)
			assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseExpired, tc.actions)
			gate := report.GateStates["gate.receipt"][replayKey]
			last := gate.Slots["last_alert"].TimeVal
			if gate.Pins["confirmed"] != gatedomain.TriTrue || last == nil || !last.Equal(replayEpoch().Add(tc.receipt)) {
				t.Fatalf("synthetic success did not reach receipt gate at %s: %+v", replayEpoch().Add(tc.receipt), gate)
			}
			if len(report.Actions) == 2 && report.Actions[0].OperationID == report.Actions[1].OperationID {
				t.Fatalf("repeat reused previous operation ID: %+v", report.Actions)
			}
		})
	}
}

func assertAlarmReport(t *testing.T, report replay.ReplayReport, err error, spy *replaySpy, phase timeoutdomain.TimeoutPhase, actions int) {
	t.Helper()
	if err != nil || report.TimeoutPhases[slaTimer][replayKey] != phase || len(report.Actions) != actions {
		t.Fatalf("want timeout %s and %d alarms: report=%+v err=%v", phase, actions, report, err)
	}
	requests, reconciles := spy.calls()
	if len(requests) != actions || len(reconciles) != 0 {
		t.Fatalf("underlying calls: %d execute, %d reconcile; want %d execute", len(requests), len(reconciles), actions)
	}
	if actions > 0 && report.ReflexPhases[slaAction][replayKey] != reflexdomain.PhaseSucceeded {
		t.Fatalf("alarm did not succeed: %v", report.ReflexPhases)
	}
	auditByOperation := make(map[string]replay.RecordedAction, len(report.Actions))
	for _, action := range report.Actions {
		if _, duplicate := auditByOperation[action.OperationID]; duplicate {
			t.Fatalf("duplicate audit operation %q: %+v", action.OperationID, report.Actions)
		}
		auditByOperation[action.OperationID] = action
	}
	if len(auditByOperation) != actions {
		t.Fatalf("audit operation count = %d; want %d: %+v", len(auditByOperation), actions, report.Actions)
	}
	for i, req := range requests {
		audit, ok := auditByOperation[req.Causal.OperationID]
		if req.Causal.ResourceKey != replayKey || req.Causal.OperationID == "" || !ok ||
			audit.IsReconcile || audit.Status != spi.ActionStatusSucceeded {
			t.Fatalf("alarm %d: request=%+v audit=%+v", i, req, audit)
		}
	}
	assertCanonicalActionOrder(t, report.Actions)
}

func assertCanonicalActionOrder(t *testing.T, actions []replay.RecordedAction) {
	t.Helper()
	if !slices.IsSortedFunc(actions, func(a, b replay.RecordedAction) int {
		return strings.Compare(a.OperationID, b.OperationID)
	}) {
		t.Fatalf("actions are not in canonical operation order: %+v", actions)
	}
}

func testReplayLogicalClock(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+receiptGateHCL+retirementHCL)
	oldObservation := slaEvent("older-unrelated", "other", "terminal", 1, 5*time.Minute)
	const deadline = 40 * time.Minute
	start := slaEvent("start", replayKey, "started", 1, 10*time.Minute)
	explicitStart := slaEvent("explicit-start", replayKey, "started", 1, 25*time.Minute)
	explicitStart.LogicalNow = ptr(replayEpoch().Add(10 * time.Minute))
	for _, tc := range []struct {
		name   string
		prefix []replay.StreamRecord
	}{
		{"ObservedAtDoesNotRewind", []replay.StreamRecord{start, oldObservation, replayTick(30*time.Minute - time.Millisecond)}},
		{"ExplicitEventAndCombinedTick", []replay.StreamRecord{explicitStart, replayAbsoluteTick(20*time.Minute, 20*time.Minute-time.Millisecond)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("BeforeDeadline", func(t *testing.T) {
				spy := newReplaySpy()
				report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, StartAt: replayEpoch()}, tc.prefix...)
				assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseArmed, 0)
			})
			t.Run("AtDeadline", func(t *testing.T) {
				spy := newReplaySpy()
				stream := append(slices.Clone(tc.prefix), replayTick(time.Millisecond))
				report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, StartAt: replayEpoch()}, stream...)
				assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseExpired, 1)
				assertReplayTimeSlot(t, report.GateStates["gate.receipt"][replayKey], "last_alert", replayEpoch().Add(deadline))
			})
		})
	}
	for _, tc := range []struct {
		name   string
		prefix []replay.StreamRecord
		at     time.Duration
	}{
		{"BeforeConfiguredStart", nil, 9 * time.Minute},
		{"BehindRelativeAdvance", []replay.StreamRecord{replayTick(10 * time.Minute)}, 15 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newReplaySpy()
			// This direct handoff would write if routed before checking the clock.
			rejected := slaEvent("backdated-handoff", replayKey, "handoff", 1, time.Hour)
			rejected.LogicalNow = ptr(replayEpoch().Add(tc.at))
			stream := append(slices.Clone(tc.prefix), rejected)
			_, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, StartAt: replayEpoch().Add(10 * time.Minute)}, stream...)
			writes, reads := spy.calls()
			if err == nil || len(writes)+len(reads) != 0 {
				t.Fatalf("backdated record must fail before dispatch: writes=%+v reads=%+v err=%v", writes, reads, err)
			}
		})
	}
}

func testReplayEventDrivenDeadline(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+receiptGateHCL)
	start := slaEvent("start", replayKey, "started", 1, 0)
	const deadline = 30 * time.Minute
	t.Run("BeforeDeadline", func(t *testing.T) {
		spy := newReplaySpy()
		unrelated := slaEvent("unrelated", "other", "terminal", 1, deadline-time.Millisecond)
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, unrelated)
		assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseArmed, 0)
	})
	t.Run("FiresBeforeTerminalRecord", func(t *testing.T) {
		spy := newReplaySpy()
		unrelated := slaEvent("unrelated", "other", "terminal", 1, deadline)
		terminal := slaEvent("terminal", replayKey, "terminal", 2, deadline+time.Minute)
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, unrelated, terminal)
		assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseIdle, 1)
		assertReplayTimeSlot(t, report.GateStates["gate.receipt"][replayKey], "last_alert", replayEpoch().Add(deadline))
	})
}

type replaySpy struct {
	runner    *replay.FakeActionRunner
	mu        sync.Mutex
	execute   []spi.ActionRequest
	reconcile []reconcileCall
}

type reconcileCall struct{ op, ref string }

func newReplaySpy(opts ...replay.FakeRunnerOption) *replaySpy {
	return &replaySpy{runner: replay.NewFakeActionRunner(opts...)}
}

func (s *replaySpy) Kind() string { return s.runner.Kind() }

func (s *replaySpy) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	s.mu.Lock()
	snapshot := req
	snapshot.PayloadJSON = slices.Clone(req.PayloadJSON)
	s.execute = append(s.execute, snapshot)
	s.mu.Unlock()
	return s.runner.Execute(ctx, req)
}

func (s *replaySpy) Reconcile(ctx context.Context, op, ref string) (spi.ActionReceipt, error) {
	s.mu.Lock()
	s.reconcile = append(s.reconcile, reconcileCall{op, ref})
	s.mu.Unlock()
	return s.runner.Reconcile(ctx, op, ref)
}

func (s *replaySpy) calls() ([]spi.ActionRequest, []reconcileCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.execute), slices.Clone(s.reconcile)
}

const fanoutHCL = `
reflex "fixture_notice" "z_second" {
 on = rising(gate.run.active)
 subject = "z:${self.key}"
}
reflex "fixture_notice" "a_first" {
 on = rising(gate.run.active)
 subject = "a:${self.key}"
}
`

func testReplayOperationFanout(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+fanoutHCL)
	a := slaEvent("start-A", "A", "started", 1, 0)
	b := slaEvent("start-B", "B", "started", 1, time.Second)
	wantKeys := []string{"A", "A", "B", "B"}
	wantSubjects := []string{"a:A", "z:A", "a:B", "z:B"}
	var baseline []string
	for _, stream := range [][]replay.StreamRecord{{a, b}, {a, b}, {a, b, a}} {
		spy := newReplaySpy()
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, stream...)
		writes, reads := spy.calls()
		if err != nil || len(writes) != 4 || len(reads) != 0 || len(report.Actions) != 4 {
			t.Fatalf("want two writes per key: writes=%+v reads=%+v report=%+v err=%v", writes, reads, report, err)
		}
		assertCanonicalActionOrder(t, report.Actions)
		auditByOperation := make(map[string]replay.RecordedAction, len(report.Actions))
		for _, action := range report.Actions {
			if _, duplicate := auditByOperation[action.OperationID]; duplicate {
				t.Fatalf("duplicate audit operation %q: %+v", action.OperationID, report.Actions)
			}
			auditByOperation[action.OperationID] = action
		}
		ids, seen := make([]string, 0, len(writes)), make(map[string]bool, len(writes))
		for i, req := range writes {
			var payload map[string]string
			id := req.Causal.OperationID
			audit, audited := auditByOperation[id]
			if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil || payload["subject"] != wantSubjects[i] ||
				req.Causal.ResourceKey != wantKeys[i] || id == "" || seen[id] || !audited || audit.Status != spi.ActionStatusSucceeded || audit.IsReconcile {
				t.Fatalf("dispatch %d is aliased, out of order, or unaudited: request=%+v payload=%s audit=%+v", i, req, req.PayloadJSON, audit)
			}
			ids, seen[id] = append(ids, id), true
		}
		if len(auditByOperation) != len(writes) {
			t.Fatalf("audit contains unexpected actions: writes=%+v actions=%+v", writes, report.Actions)
		}
		// A's first active edge is rising count 1 and its first gate outbox entry.
		preimage := plan.PlanRevision + "|reflex.fixture_notice.a_first|A|gate.run.active#1|1"
		if want := fmt.Sprintf("%x", sha256.Sum256([]byte(preimage))); ids[0] != want {
			t.Fatalf("first operation ID = %q, want %q for %q", ids[0], want, preimage)
		}
		if baseline == nil {
			baseline = ids
		} else if !slices.Equal(ids, baseline) {
			t.Fatalf("identity drifted on replay or duplicate event: got %v want %v", ids, baseline)
		}
	}
}

const canonicalOrderHCL = `
signal "fixture_alpha" "start" {}
signal "fixture_beta" "start" {}
gate "alpha" {
 key_by = string
 on "start" {
  from = signal.fixture_alpha.start
  key = self.event.id
 }
 merge {
  status = latest_by_revision(on.start.rev, on.start.status)
 }
 derived {
  active = status == "started"
 }
}
gate "beta" {
 key_by = string
 on "start" {
  from = signal.fixture_beta.start
  key = self.event.id
 }
 merge {
  status = latest_by_revision(on.start.rev, on.start.status)
 }
 derived {
  active = status == "started"
 }
}
reflex "fixture_notice" "alpha" {
 on = rising(gate.alpha.active)
 subject = "alpha:${self.key}"
}
reflex "fixture_notice" "beta" {
 on = rising(gate.beta.active)
 subject = "beta:${self.key}"
}
`

func testReplayCanonicalActionOrder(t *testing.T) {
	fields := map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String}
	plan := replayPlan(t, canonicalOrderHCL,
		replaySignal("fixture_alpha", fields),
		replaySignal("fixture_beta", fields),
		replayReflex("fixture_notice", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO, map[string]cty.Type{"subject": cty.String}))
	alpha := replayEvent("start-alpha", "fixture_alpha", "start", "run", 0, `{"id":"run","rev":1,"status":"started"}`)
	beta := replayEvent("start-beta", "fixture_beta", "start", "run", 0, `{"id":"run","rev":1,"status":"started"}`)
	orders := [][]replay.StreamRecord{{alpha, beta}, {beta, alpha}}
	var wantActions []byte
	for round := range 16 {
		for orderIndex, stream := range orders {
			spy := newReplaySpy()
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, stream...)
			writes, reads := spy.calls()
			if err != nil || len(writes) != 2 || len(reads) != 0 || len(report.Actions) != 2 {
				t.Fatalf("round %d order %d: writes=%+v reads=%+v actions=%+v err=%v", round, orderIndex, writes, reads, report.Actions, err)
			}
			assertCanonicalActionOrder(t, report.Actions)
			subjects := make([]string, 0, len(report.Actions))
			for _, action := range report.Actions {
				var payload map[string]string
				if action.OperationID == "" || action.RemoteRef != "fake:"+action.OperationID || action.IsReconcile ||
					action.Status != spi.ActionStatusSucceeded || action.Attempt != 1 || json.Unmarshal(action.PayloadJSON, &payload) != nil {
					t.Fatalf("round %d order %d: incomplete audit fields: %+v", round, orderIndex, action)
				}
				subjects = append(subjects, payload["subject"])
			}
			slices.Sort(subjects)
			if !slices.Equal(subjects, []string{"alpha:run", "beta:run"}) || report.Actions[0].OperationID == report.Actions[1].OperationID {
				t.Fatalf("round %d order %d: actions must contain both fanouts exactly once: %+v", round, orderIndex, report.Actions)
			}
			encoded := replayJSON(t, report.Actions)
			if wantActions == nil {
				wantActions = encoded
			} else if !bytes.Equal(encoded, wantActions) {
				t.Fatalf("round %d order %d: actions JSON drifted:\n got %s\nwant %s", round, orderIndex, encoded, wantActions)
			}
		}
	}
}

const mergeHCL = `
signal "fixture_pr" "pr" {}
signal "fixture_ci" "checks" {}
signal "fixture_review" "review" {}
gate "pr_auto_merge" {
 key_by = number
 on "pr" {
  from = signal.fixture_pr.pr
  key = self.event.pr_number
 }
 on "ci" {
  from = signal.fixture_ci.checks
  key = self.event.pr_number
 }
 on "review" {
  from = signal.fixture_review.review
  key = self.event.pr_number
 }
 merge {
  head_sha = latest_by_revision(on.pr.rev, on.pr.head_sha)
  labels = latest_by_revision(on.pr.rev, on.pr.labels)
  ci_sha = latest_by_revision(on.ci.rev, on.ci.head_sha)
  ci_green = latest_by_revision(on.ci.rev, on.ci.green)
  review_sha = latest_by_revision(on.review.rev, on.review.head_sha)
  approved = latest_by_revision(on.review.rev, on.review.approved)
 }
 derived {
  ready = head_sha != null && ci_sha == head_sha && review_sha == head_sha && ci_green && approved && contains(labels, "非关键路径")
 }
}
reflex "fixture_merge" "merge" {
 on = rising(gate.pr_auto_merge.ready)
 expected_head_sha = gate.pr_auto_merge.head_sha
 require {
  condition = gate.pr_auto_merge.ready
  unchanged = [%s]
 }
}
`

const liveHeadHCL = `
signal "fixture_pr" "pr" {}
gate "pr_auto_merge" {
 key_by = number
 on "pr" {
  from = signal.fixture_pr.pr
  key = self.event.pr_number
 }
 merge {
  reviewed_head = latest_by_revision(on.pr.rev, on.pr.reviewed_head)
  reviewed = latest_by_revision(on.pr.rev, on.pr.reviewed)
 }
 derived {
  ready = reviewed == true
 }
}
gate "zz_head" {
 key_by = number
 on "pr" {
  from = signal.fixture_pr.pr
  key = self.event.pr_number
 }
 merge {
  head_sha = latest_by_revision(on.pr.rev, on.pr.head_sha)
  allow = latest_by_revision(on.pr.rev, on.pr.allow)
 }
 derived {
  known = head_sha != null
  allowed = allow == true
 }
}
reflex "fixture_merge" "merge" {
 on = rising(gate.pr_auto_merge.ready)
 expected_head_sha = gate.pr_auto_merge.reviewed_head
 require {
  condition = gate.zz_head[42].allowed
  unchanged = [gate.zz_head[42].head_sha]
 }
}
`

func mergeFixture(t *testing.T, mode spi.IdempotencyClass, exec spi.ExecutionClass, source, replacement string) (*lang.CompiledPlan, []replay.StreamRecord) {
	t.Helper()
	pr := replaySignal("fixture_pr", map[string]cty.Type{"pr_number": cty.Number, "rev": cty.Number, "head_sha": cty.String, "labels": cty.List(cty.String)})
	ci := replaySignal("fixture_ci", map[string]cty.Type{"pr_number": cty.Number, "rev": cty.Number, "head_sha": cty.String, "green": cty.Bool, "live_head": cty.String})
	review := replaySignal("fixture_review", map[string]cty.Type{"pr_number": cty.Number, "rev": cty.Number, "head_sha": cty.String, "approved": cty.Bool})
	plan := replayPlan(t, source, pr, ci, review, replayReflex("fixture_merge", mode, exec, map[string]cty.Type{"expected_head_sha": cty.String}))
	return plan, []replay.StreamRecord{
		replayEvent("pr", "fixture_pr", "pr", "42", 0, `{"pr_number":42,"rev":1,"head_sha":"old","labels":["非关键路径"]}`),
		replayEvent("review", "fixture_review", "review", "42", time.Second, `{"pr_number":42,"rev":1,"head_sha":"old","approved":true}`),
		replayEvent("ci", "fixture_ci", "checks", "42", 2*time.Second, fmt.Sprintf(`{"pr_number":42,"rev":2,"head_sha":"old","green":true,"live_head":%q}`, replacement)),
	}
}

func testReplayCASAndRecovery(t *testing.T) {
	lost := errors.New("receipt transport closed")
	for _, tc := range []struct {
		name                 string
		mode                 spi.IdempotencyClass
		exec                 spi.ExecutionClass
		execute              replay.ScriptedStep
		reconcile            []replay.ScriptedStep
		ticks                int
		phase                reflexdomain.ReflexPhase
		executes, reconciles int
	}{
		{"Conflict409", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, replay.ScriptedStep{Status: spi.ActionStatusConflict, ErrorMessage: "409 Conflict"}, nil, 3, reflexdomain.PhaseAborted, 1, 0},
		{"ReconcilePending", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, replay.ScriptedStep{TransportErr: lost}, []replay.ScriptedStep{{Status: spi.ActionStatusPending}}, 1, reflexdomain.PhaseReconciling, 1, 1},
		{"ReconcileSucceeded", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, replay.ScriptedStep{TransportErr: lost}, []replay.ScriptedStep{{Status: spi.ActionStatusPending}, {Status: spi.ActionStatusSucceeded, RemoteRef: "confirmed/42"}}, 2, reflexdomain.PhaseSucceeded, 1, 2},
		{"NonReplayableLost", spi.IdempotencyNonReplayable, spi.ExecutionPureNetworkIO, replay.ScriptedStep{TransportErr: lost}, nil, 3, reflexdomain.PhaseUnknown, 1, 0},
		{"RequireLocalSafe", spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload, replay.ScriptedStep{Status: spi.ActionStatusSucceeded}, nil, 3, reflexdomain.PhaseManualReview, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, input := mergeFixture(t, tc.mode, tc.exec, fmt.Sprintf(mergeHCL, "gate.pr_auto_merge.head_sha"), "old")
			const script = "fixture.fixture_merge"
			spy := newReplaySpy(replay.WithExecuteScript(script, tc.execute), replay.WithReconcileScript(script, tc.reconcile...))
			if spy.Kind() != "fake_local" {
				t.Fatalf("fixture must use the default local runner, got %q", spy.Kind())
			}
			for range tc.ticks {
				input = append(input, replayTick(time.Second))
			}
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, input...)
			assertMergeReplay(t, report, err, spy, tc.phase, tc.executes, tc.reconciles)
			if tc.execute.Status == spi.ActionStatusConflict && (report.Actions[0].Status != spi.ActionStatusConflict || report.Actions[0].ErrorMessage != "409 Conflict") {
				t.Fatalf("CAS receipt not audited: %+v", report.Actions[0])
			}
			if tc.reconciles == 2 && (report.Actions[1].Status != spi.ActionStatusPending || report.Actions[2].Status != spi.ActionStatusSucceeded || report.Actions[2].RemoteRef != "confirmed/42") {
				t.Fatalf("lost receipt did not reconcile Pending -> Succeeded: %+v", report.Actions)
			}
		})
	}
}

func assertMergeReplay(t *testing.T, report replay.ReplayReport, err error, spy *replaySpy, phase reflexdomain.ReflexPhase, executes, reconciles int) {
	t.Helper()
	if err != nil || report.ReflexPhases[mergeAction]["42"] != phase || report.GateStates["gate.pr_auto_merge"]["42"].Pins["ready"] != gatedomain.TriTrue {
		t.Fatalf("want ready gate and reflex %s: report=%+v err=%v", phase, report, err)
	}
	writes, reads := spy.calls()
	if len(writes) != executes || len(reads) != reconciles || len(report.Actions) != executes+reconciles {
		t.Fatalf("want %d executes and %d reconciles: execute=%+v reconcile=%+v audit=%+v", executes, reconciles, writes, reads, report.Actions)
	}
	if executes == 0 {
		return
	}
	req := writes[0]
	var payload map[string]string
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil || payload["expected_head_sha"] != "old" || req.Causal.ResourceKey != "42" {
		t.Fatalf("CAS request misses stale-write fence: %+v (%s, %v)", req.Causal, req.PayloadJSON, err)
	}
	if req.Causal.OperationID == "" || report.Actions[0].IsReconcile || report.Actions[0].OperationID != req.Causal.OperationID {
		t.Fatalf("execute audit mismatch: %+v", report.Actions)
	}
	for i, call := range reads {
		a := report.Actions[executes+i]
		if call.op != req.Causal.OperationID || !a.IsReconcile || a.OperationID != call.op {
			t.Fatalf("reconcile identity drifted: call=%+v audit=%+v", call, a)
		}
	}
}

func testReplayUnchanged(t *testing.T) {
	// The second PR observation raises the first gate and updates the second in the same turn.
	// A normal next record would arrive after outbox quiescence and miss this boundary.
	plan := replayPlan(t, liveHeadHCL,
		replaySignal("fixture_pr", map[string]cty.Type{"pr_number": cty.Number, "rev": cty.Number, "head_sha": cty.String, "reviewed_head": cty.String, "reviewed": cty.Bool, "allow": cty.Bool}),
		replayReflex("fixture_merge", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, map[string]cty.Type{"expected_head_sha": cty.String}))
	for _, tc := range []struct {
		name, head, warning string
		allow               bool
		phase               reflexdomain.ReflexPhase
		executes            int
	}{
		{"SameValueNewEvidence", "old", "", true, reflexdomain.PhaseSucceeded, 1},
		{"DependencyChangedBeforeDispatch", "new", "dependency_changed", true, reflexdomain.PhaseAborted, 0},
		{"ConditionFalseBeforeDispatch", "old", "", false, reflexdomain.PhaseAborted, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := []replay.StreamRecord{
				replayEvent("initial", "fixture_pr", "pr", "42", 0, `{"pr_number":42,"rev":1,"head_sha":"old","reviewed_head":"old","reviewed":false,"allow":true}`),
				replayEvent("approved", "fixture_pr", "pr", "42", time.Second, fmt.Sprintf(`{"pr_number":42,"rev":2,"head_sha":%q,"reviewed_head":"old","reviewed":true,"allow":%t}`, tc.head, tc.allow)),
			}
			spy := newReplaySpy()
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, input...)
			assertMergeReplay(t, report, err, spy, tc.phase, tc.executes, 0)
			live := report.GateStates["gate.zz_head"]["42"]
			allowed := gatedomain.TriFalse
			if tc.allow {
				allowed = gatedomain.TriTrue
			}
			if string(live.Slots["head_sha"].ValueJSON) != fmt.Sprintf("%q", tc.head) || live.Pins["allowed"] != allowed {
				t.Fatalf("live head or approval never reached the second gate: %+v", live)
			}
			if tc.warning != "" && !strings.Contains(strings.Join(report.Warnings, " "), tc.warning) {
				t.Fatalf("expected dependency_changed rather than a generic rejection: %v", report.Warnings)
			}
		})
	}
}

func testReplayReconcileDeadline(t *testing.T) {
	plan, input := mergeFixture(t, spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, fmt.Sprintf(mergeHCL, "gate.pr_auto_merge.head_sha"), "old")
	const retry = actors.DefaultReflexRetryTTL
	stream := append(slices.Clone(input), replayTick(retry-time.Millisecond), replayTick(time.Millisecond), replayTick(retry))
	for _, tc := range []struct {
		name         string
		ticks, reads int
		phase        reflexdomain.ReflexPhase
	}{
		{"NoTick", 0, 0, reflexdomain.PhaseReconciling},
		{"OneMillisecondEarly", 1, 0, reflexdomain.PhaseReconciling},
		{"ExactRetryDeadline", 2, 1, reflexdomain.PhaseReconciling},
		{"SecondRetryDeadline", 3, 2, reflexdomain.PhaseSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const script = "fixture.fixture_merge"
			spy := newReplaySpy(
				replay.WithExecuteScript(script, replay.ScriptedStep{TransportErr: errors.New("receipt transport closed")}),
				replay.WithReconcileScript(script, replay.ScriptedStep{Status: spi.ActionStatusPending}, replay.ScriptedStep{Status: spi.ActionStatusSucceeded, RemoteRef: "confirmed-at-retry"}),
			)
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, stream[:len(input)+tc.ticks]...)
			assertMergeReplay(t, report, err, spy, tc.phase, 1, tc.reads)
			if tc.reads > 0 && report.Actions[1].Status != spi.ActionStatusPending {
				t.Fatalf("first reconciliation must record Pending: %+v", report.Actions)
			}
			if tc.reads == 2 && (report.Actions[2].RemoteRef != "confirmed-at-retry" || report.Actions[2].Status != spi.ActionStatusSucceeded) {
				t.Fatalf("terminal receipt missing at second retry: %+v", report.Actions)
			}
		})
	}
}

func testReplayCustomRunnerForwarding(t *testing.T) {
	plan, input := mergeFixture(t, spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload, fmt.Sprintf(mergeHCL, "gate.pr_auto_merge.head_sha"), "old")
	for _, tc := range []struct {
		kind   string
		phase  reflexdomain.ReflexPhase
		writes int
	}{
		{"nib", reflexdomain.PhaseSucceeded, 1},
		{"fake_local", reflexdomain.PhaseManualReview, 0},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			spy := newReplaySpy(replay.WithRunnerKind(tc.kind))
			report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, AuthzEpoch: 7}, input...)
			assertMergeReplay(t, report, err, spy, tc.phase, tc.writes, 0)
			if tc.writes == 0 {
				return
			}
			writes, _ := spy.calls()
			if req := writes[0]; req.Causal.PlanRevision != plan.PlanRevision || req.Causal.AuthzEpoch != 7 || req.Execution != spi.ExecutionComplexOffload || report.Actions[0].Status != spi.ActionStatusSucceeded {
				t.Fatalf("custom runner lost dispatch metadata or success: request=%+v audit=%+v", req, report.Actions)
			}
		})
	}
}

const pendingRetireHCL = `
nerv {
 retire "handoff_complete" {
  on = reflex.fixture_merge.finish.succeeded
 }
}
reflex "fixture_merge" "finish" {
 on = signal.fixture_ci.checks
 when = self.event.live_head == "retire"
 expected_head_sha = "retirement-handoff"
}
`

func testReplayRevokePendingReflex(t *testing.T) {
	plan, input := mergeFixture(t, spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO, fmt.Sprintf(mergeHCL, "gate.pr_auto_merge.head_sha")+pendingRetireHCL, "old")
	const retry = actors.DefaultReflexRetryTTL
	for _, path := range []struct {
		name   string
		record replay.StreamRecord
		unit   replay.UnitStatus
		reason string
	}{
		{"ExplicitRevoke", replay.StreamRecord{Kind: replay.RecordRevoke, AuthzEpoch: 8}, replay.UnitActive, ""},
		{"RetireFromAnotherReflex", replayEvent("retire-trigger", "fixture_ci", "checks", "42", 3*time.Second, `{"pr_number":42,"rev":1,"head_sha":"old","green":true,"live_head":"retire"}`), replay.UnitResolved, "handoff_complete"},
	} {
		t.Run(path.name, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				status spi.ActionStatus
				remote string
				phase  reflexdomain.ReflexPhase
			}{
				{"ConfirmedNotExecuted", spi.ActionStatusFailed, "", reflexdomain.PhaseAborted},
				{"ConfirmedSucceeded", spi.ActionStatusSucceeded, "original-write-receipt", reflexdomain.PhaseSucceeded},
			} {
				t.Run(tc.name, func(t *testing.T) {
					const script = "fixture.fixture_merge"
					spy := newReplaySpy(
						replay.WithExecuteScript(script, replay.ScriptedStep{TransportErr: errors.New("receipt transport closed")}, replay.ScriptedStep{Status: spi.ActionStatusSucceeded}),
						replay.WithReconcileScript(script, replay.ScriptedStep{Status: spi.ActionStatusPending}, replay.ScriptedStep{Status: tc.status, RemoteRef: tc.remote}),
					)
					stream := append(slices.Clone(input), replayTick(retry), path.record, replayTick(retry), replayTick(retry))
					report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, AuthzEpoch: 7}, stream...)
					writes, reads := spy.calls()
					wantWrites := 1
					if path.unit == replay.UnitResolved {
						wantWrites++
					}
					if err != nil || report.UnitStatus != path.unit || report.RetireReason != path.reason || report.ReflexPhases[mergeAction]["42"] != tc.phase ||
						len(writes) != wantWrites || len(reads) != 2 || len(report.Actions) != wantWrites+2 {
						t.Fatalf("revocation lost reconciliation or allowed a new write: report=%+v writes=%+v reads=%+v err=%v", report, writes, reads, err)
					}
					original := writes[0].Causal.OperationID
					if original == "" || reads[0].op != original || reads[1].op != original ||
						(wantWrites == 2 && (writes[1].Causal.EventID != "retire-trigger" || writes[1].Causal.OperationID == original || report.ReflexPhases["reflex.fixture_merge.finish"]["42"] != reflexdomain.PhaseSucceeded)) {
						t.Fatalf("reconciliation or retirement used the wrong operation: writes=%+v reads=%+v", writes, reads)
					}
					var originalActions []replay.RecordedAction
					for _, action := range report.Actions {
						if action.OperationID == original {
							originalActions = append(originalActions, action)
						}
					}
					if len(originalActions) != 3 || originalActions[0].IsReconcile || !originalActions[1].IsReconcile || !originalActions[2].IsReconcile ||
						originalActions[1].Status != spi.ActionStatusPending || originalActions[2].Status != tc.status ||
						(tc.remote != "" && originalActions[2].RemoteRef != tc.remote) {
						t.Fatalf("missing pending or terminal reconciliation receipt: %+v", report.Actions)
					}
					assertCanonicalActionOrder(t, report.Actions)
				})
			}
		})
	}
}

const retirementHCL = `
nerv {
 retire "chained_ok" {
  on = reflex.fixture_notice.chain.succeeded
 }
 retire "upstream_aborted" {
  on = signal.fixture_status.run
  when = self.event.status == "failed"
 }
}
reflex "fixture_notice" "chain" {
 on = signal.fixture_status.run
 when = self.event.status == "handoff"
 subject = self.event.id
}
`

func testReplayRevokeAndRetire(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+retirementHCL)
	start := slaEvent("start", replayKey, "started", 1, 0)
	// The signal, timeout and reflex reuse the same raw resource key.
	chain := slaEvent("handoff", replayKey, "handoff", 0, time.Minute)
	extra := slaEvent("later-handoff", "another-run", "handoff", 0, 2*time.Minute)
	t.Run("SuccessTombstone", func(t *testing.T) {
		spy := newReplaySpy()
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, chain, extra, replayTick(24*time.Hour))
		if err != nil || report.UnitStatus != replay.UnitResolved || report.RetireReason != "chained_ok" ||
			report.TimeoutPhases[slaTimer][replayKey] != timeoutdomain.PhaseRevoked || report.ReflexPhases["reflex.fixture_notice.chain"][replayKey] != reflexdomain.PhaseSucceeded {
			t.Fatalf("confirmed handoff must retire and revoke the armed timer: %+v err=%v", report, err)
		}
		writes, reads := spy.calls()
		if len(writes) != 1 || writes[0].Causal.EventID != "handoff" || len(reads) != 0 || len(report.Actions) != 1 || report.Actions[0].Status != spi.ActionStatusSucceeded {
			t.Fatalf("tombstoned unit emitted new effects: writes=%+v reads=%+v audit=%+v", writes, reads, report.Actions)
		}
	})
	t.Run("FailureDoesNotRetireOnDispatch", func(t *testing.T) {
		spy := newReplaySpy(replay.WithExecuteScript("fixture.fixture_notice", replay.ScriptedStep{Status: spi.ActionStatusFailed}))
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, chain)
		if err != nil || report.UnitStatus != replay.UnitActive || report.RetireReason != "" || report.TimeoutPhases[slaTimer][replayKey] != timeoutdomain.PhaseArmed ||
			report.ReflexPhases["reflex.fixture_notice.chain"][replayKey] != reflexdomain.PhaseManualReview {
			t.Fatalf("failed dispatch retired the unit or changed its timer: %+v err=%v", report, err)
		}
	})
	t.Run("ExplicitRevoke", func(t *testing.T) {
		spy := newReplaySpy()
		revoke := replay.StreamRecord{Kind: replay.RecordRevoke, AuthzEpoch: 8}
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, AuthzEpoch: 7}, start, revoke, replayTick(24*time.Hour))
		writes, reads := spy.calls()
		if err != nil || report.UnitStatus != replay.UnitActive || report.RetireReason != "" ||
			report.TimeoutPhases[slaTimer][replayKey] != timeoutdomain.PhaseRevoked || len(report.Actions)+len(writes)+len(reads) != 0 {
			t.Fatalf("revoke must stop the armed timer without retiring the unit: %+v writes=%+v reads=%+v err=%v", report, writes, reads, err)
		}
	})
	t.Run("RevocationEpochCannotRegress", func(t *testing.T) {
		spy := newReplaySpy()
		_, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy, AuthzEpoch: 7}, start,
			replay.StreamRecord{Kind: replay.RecordRevoke, AuthzEpoch: 8}, replay.StreamRecord{Kind: replay.RecordRevoke, AuthzEpoch: 7})
		if err == nil {
			t.Fatal("accepted a lower authorization epoch after revoke")
		}
	})
}

func testReplayExternalRetirement(t *testing.T) {
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+retirementHCL)
	start := slaEvent("start", replayKey, "started", 3, 0)
	t.Run("SkipsHydrationAfterTombstone", func(t *testing.T) {
		spy := newReplaySpy()
		failed := slaEvent("upstream-failed", replayKey, "failed", 2, time.Minute)
		later := slaEvent("after-retire", "other", "handoff", 1, 2*time.Minute)
		later.Event.PayloadRef = fmt.Sprintf("sha256:%x", sha256.Sum256(later.Event.Payload))
		later.Event.Payload = nil
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, failed, later, replayTick(time.Hour))
		writes, reads := spy.calls()
		_, routedLater := report.GateStates["gate.run"]["other"]
		if err != nil || report.UnitStatus != replay.UnitResolved || report.RetireReason != "upstream_aborted" ||
			report.TimeoutPhases[slaTimer][replayKey] != timeoutdomain.PhaseRevoked || routedLater || len(writes)+len(reads)+len(report.Actions) != 0 {
			t.Fatalf("external retirement did not suppress later processing: report=%+v writes=%+v reads=%+v err=%v", report, writes, reads, err)
		}
	})
	t.Run("NonmatchingStatusLeavesUnitActive", func(t *testing.T) {
		spy := newReplaySpy()
		unmatched := slaEvent("upstream-other", replayKey, "waiting", 2, time.Minute)
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan, Runner: spy}, start, unmatched)
		assertAlarmReport(t, report, err, spy, timeoutdomain.PhaseArmed, 0)
		if report.UnitStatus != replay.UnitActive || report.RetireReason != "" {
			t.Fatalf("nonmatching observation retired the unit: %+v", report)
		}
	})
}

type replayBlobSpy struct {
	data []byte
	mu   sync.Mutex
	gets []string
}

func (*replayBlobSpy) Put(context.Context, []byte, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errors.New("unexpected Put during replay")
}

func (b *replayBlobSpy) Get(_ context.Context, digest string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gets = append(b.gets, digest)
	return slices.Clone(b.data), nil
}

func (*replayBlobSpy) Stat(context.Context, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errors.New("unexpected Stat during replay")
}

func (*replayBlobSpy) Delete(context.Context, string) error {
	return errors.New("unexpected Delete during replay")
}

func testReplayClaimCheck(t *testing.T) {
	const direct = `
reflex "fixture_notice" "claim" {
 on = signal.fixture_status.run
 subject = self.key
}
`
	plan := slaPlan(t, fmt.Sprintf(slaHCL, "")+direct)
	record := slaEvent("offloaded", replayKey, "started", 1, 0)
	body := []byte(fmt.Sprintf(`{"id":%q,"rev":1,"status":"started","extra":%q}`, replayKey, strings.Repeat("a", spi.ClaimCheckThresholdBytes)))
	record.Event.Payload, record.Event.PayloadRef = nil, fmt.Sprintf("sha256:%x", sha256.Sum256(body))
	// Keep the tampered blob valid and business-equivalent JSON, so only digest verification rejects it.
	tampered := bytes.Replace(body, []byte(`"extra":"a`), []byte(`"extra":"b`), 1)
	if bytes.Equal(body, tampered) || !json.Valid(tampered) || len(body) <= spi.ClaimCheckThresholdBytes {
		t.Fatal("invalid tamper fixture")
	}
	for _, tc := range []struct {
		name   string
		body   []byte
		accept bool
	}{
		{"MatchingDigest", body, true}, {"MissingStore", nil, false}, {"DigestMismatch", tampered, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := newReplaySpy()
			cfg := replay.ReplayConfig{Plan: plan, Runner: runner}
			store := &replayBlobSpy{data: tc.body}
			if tc.body != nil {
				cfg.Blobs = store
			}
			records, err := replay.LoadStream(strings.NewReader(replayWire(t, []replay.StreamRecord{record})))
			if err != nil || len(records) != 1 || records[0].Event == nil || records[0].Event.PayloadRef != record.Event.PayloadRef || len(records[0].Event.Payload) != 0 {
				t.Fatalf("expected one decoded reference-only record: records=%+v err=%v", records, err)
			}
			harness, err := replay.NewReplayHarness(cfg)
			if err != nil {
				t.Fatal(err)
			}
			callerEvent := records[0].Event
			report, err := harness.Run(t.Context(), records)
			if tc.body != nil && !slices.Equal(store.gets, []string{record.Event.PayloadRef}) {
				t.Fatalf("wrong blob lookup: %v", store.gets)
			}
			writes, reads := runner.calls()
			if tc.accept {
				if err != nil || len(writes) != 1 || len(reads) != 0 || len(report.Actions) != 1 || writes[0].Causal.EventID != "offloaded" ||
					report.ReflexPhases["reflex.fixture_notice.claim"][replayKey] != reflexdomain.PhaseSucceeded || report.GateStates["gate.run"][replayKey].Pins["active"] != gatedomain.TriTrue {
					t.Fatalf("valid blob did not hydrate and dispatch in the same turn: report=%+v writes=%+v reads=%+v err=%v", report, writes, reads, err)
				}
			} else if err == nil || len(writes)+len(reads)+len(report.Actions) != 0 {
				t.Fatalf("invalid reference was not rejected before effects: report=%+v writes=%+v reads=%+v err=%v", report, writes, reads, err)
			}
			if records[0].Event != callerEvent || len(callerEvent.Payload) != 0 || callerEvent.PayloadRef != record.Event.PayloadRef {
				t.Fatal("hydration mutated caller-owned decoded records")
			}
		})
	}
}

func testReplayStreamErrors(t *testing.T) {
	const valid = ` {"kind":"tick","advance_ms":1}`
	base := slaEvent("valid-envelope", replayKey, "started", 1, time.Minute)
	noRoots := *base.Event
	noRoots.RootEventIDs = nil
	zeroObserved := *base.Event
	zeroObserved.ObservedAt = time.Time{}
	const absolute = `{"kind":"tick","logical_now":"2026-01-02T00:00:00Z"}`
	for _, tc := range []struct{ name, line string }{
		{"Malformed", `{"kind":`},
		{"TrailingObject", valid + ` {}`},
		{"UnknownField", `{"kind":"tick","advance_ms":1,"surprise":true}`},
		{"UnknownKind", `{"kind":"unknown"}`},
		{"NullRecord", `null`},
		{"MissingEvent", `{"kind":"event","event":null}`},
		{"InvalidEvent", `{"kind":"event","event":{"event_id":""}}`},
		{"MissingRootLineageOnly", string(replayJSON(t, replay.StreamRecord{Kind: replay.RecordEvent, Event: &noRoots}))},
		{"ZeroObservedAtOnly", string(replayJSON(t, replay.StreamRecord{Kind: replay.RecordEvent, Event: &zeroObserved}))},
		{"NegativeAdvance", `{"kind":"tick","advance_ms":-1}`},
		{"ZeroAdvance", `{"kind":"tick","advance_ms":0}`},
		{"BackwardLogicalTime", `{"kind":"tick","logical_now":"2026-01-01T00:00:00Z"}`},
		{"ZeroRevokeEpoch", `{"kind":"revoke","authz_epoch":0}`},
		{"OverOneMiB", strings.Repeat(" ", 1<<20) + valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := replay.LoadStream(strings.NewReader(absolute + "\n\n" + tc.line + "\n" + valid))
			if err == nil || !strings.Contains(err.Error(), "line 3:") {
				t.Fatalf("expected rejection at physical line 3, got %v", err)
			}
		})
	}
	t.Run("OneByteBelowOneMiB", func(t *testing.T) {
		line := replayWire(t, []replay.StreamRecord{base})
		// The wire ends in one newline, leaving a physical line of exactly 1 MiB - 1.
		padded := strings.Repeat(" ", (1<<20)-len(line)) + line
		got, err := replay.LoadStream(strings.NewReader(valid + "\n\n" + padded))
		if err != nil || len(got) != 2 || got[1].SeqNo != 2 || got[1].Kind != replay.RecordEvent ||
			!bytes.Equal(replayJSON(t, got[1].Event), replayJSON(t, base.Event)) {
			t.Fatalf("near-limit valid event did not survive: records=%+v err=%v", got, err)
		}
	})
	t.Run("ObservedAtCanRegress", func(t *testing.T) {
		late := slaEvent("late", replayKey, "terminal", 2, time.Hour)
		early := slaEvent("early", replayKey, "started", 1, time.Minute)
		wire := replayWire(t, []replay.StreamRecord{late}) + "\n" + strings.Repeat(" ", 70*1024) + replayWire(t, []replay.StreamRecord{early}) + valid
		got, err := replay.LoadStream(strings.NewReader(wire))
		if err != nil || len(got) != 3 {
			t.Fatalf("out-of-order observations rejected: records=%+v err=%v", got, err)
		}
		if got[0].SeqNo != 1 || got[1].SeqNo != 2 || got[2].SeqNo != 3 || got[0].Event == nil || got[1].Event == nil ||
			got[0].Event.EventID != "late" || got[1].Event.EventID != "early" || !got[0].Event.ObservedAt.After(got[1].Event.ObservedAt) || got[2].AdvanceMS != 1 {
			t.Fatalf("loader sorted or dropped observations, timestamps, or record sequence: %+v", got)
		}
	})
}

func replayRequest(op string) spi.ActionRequest {
	return spi.ActionRequest{
		Causal:   protocol.CausalEnvelope{ResourceKey: replayKey, EventID: "event", OperationID: op, PlanRevision: "plan", SnapshotRevision: 1, AuthzEpoch: 1},
		Provider: "fixture", ActionType: "merge", Idempotency: spi.IdempotencyReconcilable, Execution: spi.ExecutionPureNetworkIO, PayloadJSON: []byte(`{"head":"old"}`),
	}
}

func testReplayRunnerScripts(t *testing.T) {
	t.Run("DefaultReceipt", func(t *testing.T) {
		runner := replay.NewFakeActionRunner()
		request := replayRequest("default")
		if err := request.Validate(); err != nil {
			t.Fatal(err)
		}
		receipt, err := runner.Execute(t.Context(), request)
		if runner.Kind() != "fake_local" || replay.NewFakeActionRunner(replay.WithRunnerKind("nib")).Kind() != "nib" {
			t.Fatal("runner kind did not preserve defaults and overrides")
		}
		if err != nil || receipt.OperationID != "default" || receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "fake:default" {
			t.Fatalf("default execute: receipt=%+v err=%v", receipt, err)
		}
	})
	t.Run("PriorityAndIsolation", func(t *testing.T) {
		runner := replay.NewFakeActionRunner(
			replay.WithExecuteScript("fixture.merge", replay.ScriptedStep{Status: spi.ActionStatusFailed}),
			replay.WithExecuteScript("specific", replay.ScriptedStep{Status: spi.ActionStatusConflict}, replay.ScriptedStep{Status: spi.ActionStatusSucceeded, RemoteRef: "accepted"}),
			replay.WithReconcileScript("specific", replay.ScriptedStep{Status: spi.ActionStatusPending}, replay.ScriptedStep{Status: spi.ActionStatusSucceeded, RemoteRef: "confirmed"}),
		)
		request := replayRequest("specific")
		if err := request.Validate(); err != nil {
			t.Fatal(err)
		}
		got := make([]spi.ActionReceipt, 6)
		errs := make([]error, len(got))
		got[0], errs[0] = runner.Execute(t.Context(), request)
		got[1], errs[1] = runner.Execute(t.Context(), replayRequest("fallback"))
		got[2], errs[2] = runner.Reconcile(t.Context(), "specific", "")
		got[3], errs[3] = runner.Execute(t.Context(), request)
		got[4], errs[4] = runner.Reconcile(t.Context(), "specific", "")
		got[5], errs[5] = runner.Execute(t.Context(), request)
		request.PayloadJSON[0] = '!'
		trail := runner.Recorded()
		want := []spi.ActionStatus{spi.ActionStatusConflict, spi.ActionStatusFailed, spi.ActionStatusPending, spi.ActionStatusSucceeded, spi.ActionStatusSucceeded, spi.ActionStatusSucceeded}
		assertRunnerTrail(t, got, errs, trail, want)
		if got[3].RemoteRef != "accepted" || got[4].RemoteRef != "confirmed" || got[5] != got[3] {
			t.Fatalf("script did not repeat its terminal step: %+v", got)
		}
		trail[0].PayloadJSON[0] = '?'
		trail[0].OperationID = "caller mutation"
		fresh := runner.Recorded()
		if string(fresh[0].PayloadJSON) != `{"head":"old"}` || fresh[0].OperationID != "specific" {
			t.Fatalf("caller can mutate the internal audit: %+v", fresh)
		}
	})
}

func assertRunnerTrail(t *testing.T, got []spi.ActionReceipt, errs []error, trail []replay.RecordedAction, want []spi.ActionStatus) {
	t.Helper()
	if len(trail) != len(want) {
		t.Fatalf("expected %d audit entries: %+v", len(want), trail)
	}
	for i, status := range want {
		op := "specific"
		if i == 1 {
			op = "fallback"
		}
		if errs[i] != nil || got[i].Status != status || got[i].OperationID != op || trail[i].Status != status || trail[i].OperationID != op || trail[i].IsReconcile != (i == 2 || i == 4) {
			t.Fatalf("script step %d: receipt=%+v audit=%+v err=%v; want %s for %s", i, got[i], trail[i], errs[i], status, op)
		}
	}
	if trail[0].Attempt != 1 || trail[1].Attempt != 1 || trail[3].Attempt != 2 || trail[5].Attempt != 3 || string(trail[0].PayloadJSON) != `{"head":"old"}` {
		t.Fatalf("execute attempts are not isolated per operation or payload was aliased: %+v", trail)
	}
}

func testReplayEmptyAndLimit(t *testing.T) {
	t.Run("EmptyReport", func(t *testing.T) {
		plan := slaPlan(t, fmt.Sprintf(slaHCL, ""))
		report, err := runReplay(t, replay.ReplayConfig{Plan: plan})
		if err != nil || report.PlanRevision != plan.PlanRevision || report.UnitStatus != replay.UnitActive || report.EventsProcessed != 0 || report.TicksProcessed != 0 {
			t.Fatalf("empty stream report: %+v err=%v", report, err)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(replayJSON(t, report), &obj); err != nil {
			t.Fatal(err)
		}
		for key, want := range map[string]string{"gate_states": "{}", "timeout_phases": "{}", "reflex_phases": "{}", "actions": "[]", "warnings": "[]"} {
			if string(obj[key]) != want {
				t.Errorf("%s = %s; want %s", key, obj[key], want)
			}
		}
	})
	t.Run("BoundedDrain", func(t *testing.T) {
		cfg, records := shipmentFixture(t)
		cfg.MaxDrainSteps = 1
		_, err := runReplay(t, cfg, records...)
		if !errors.Is(err, replay.ErrMaxDrainStepsExceeded) {
			t.Fatalf("bounded drain: got %v, want ErrMaxDrainStepsExceeded", err)
		}
	})
}
