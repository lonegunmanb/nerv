package replay_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

const (
	unknown     = gatedomain.TriUnknown
	triFalse    = gatedomain.TriFalse
	triTrue     = gatedomain.TriTrue
	orderGate   = "gate.supplier_order"
	mergeGate   = "gate.pr_auto_merge"
	issueGate   = "gate.issue_tracker"
	reflexAddr  = "reflex.fixture_notify.dispatch"
	timeoutAddr = "timeout.issue_wait"
)

// PENDING_IMPL: set this to false when activating the evaluator assertions.
// Skip after the public trigger so fixture and production seam failures still surface.
var evaluatorPending = true

func pendingEvaluator(t *testing.T) {
	t.Helper()
	if evaluatorPending {
		t.Skip("pending implementation in next worker")
	}
}

func evaluator(t *testing.T, plan *lang.CompiledPlan) *replay.ExprEvaluator {
	t.Helper()
	got, err := replay.NewExprEvaluator(plan)
	if err != nil || got == nil {
		t.Fatalf("construct evaluator: evaluator=%v, err=%v", got, err)
	}
	return got
}

func TestExprEvaluator_Adversarial(t *testing.T) {
	// Probe 1: GateAddresses and Edges interleave sibling methods on a shared evaluator.
	// Probe 2: GateAddresses and MergeSlots use colliding names and keys across independent scopes.
	// Probe 3: Kleene, MergeSlots, and Derived use fixed truth, value, and domain transition oracles.
	// Probe 4: DerivedFailure and EventPrivacy check rollback, context isolation, and caller ownership.
	// Probe 5: PlanArchive compiles real HCL, writes and reloads a .nervplan, then drives the evaluator.
	t.Parallel()
	t.Run("Kleene", testKleene)
	t.Run("MergeSlots", testMergeSlots)
	t.Run("Derived", testDerived)
	t.Run("DerivedFailure", testDerivedFailure)
	t.Run("GateAddresses", testGateAddresses)
	t.Run("Edges", testEdges)
	t.Run("EventPrivacy", testEventPrivacy)
	t.Run("RequireDigests", testRequireDigests)
	t.Run("PlanArchive", testPlanArchive)
}

func testKleene(t *testing.T) {
	t.Parallel()
	vars := &hcl.EvalContext{Variables: map[string]cty.Value{
		"missing_slot": cty.NullVal(cty.String), "terminal_at": cty.NullVal(cty.String),
		"started_at": cty.StringVal("2026-01-01T08:00:00+08:00"), "undecided": cty.UnknownVal(cty.String),
	}}
	for _, tc := range []struct {
		expr string
		want gatedomain.TriBool
	}{
		{`missing_slot == null`, triTrue},
		{`missing_slot != null`, triFalse},
		{`(null) == missing_slot`, triTrue},
		{`null != started_at`, triTrue},
		{`started_at != null && terminal_at == null`, triTrue},
		{`missing_slot == "x"`, unknown},
		{`missing_slot != "x"`, unknown},
		{`missing_slot == terminal_at`, unknown},
		{`missing_slot <= terminal_at`, unknown},
		{`undecided == null`, unknown},
		{`undecided != "x"`, unknown},
		{`false && (missing_slot == "x")`, triFalse},
		{`(missing_slot == "x") && false`, triFalse},
		{`(missing_slot == "x") && true`, unknown},
		{`true || (missing_slot == "x")`, triTrue},
		{`(missing_slot == "x") || true`, triTrue},
		{`(missing_slot == "x") || false`, unknown},
		{`!(missing_slot == "x")`, unknown},
		{`(missing_slot == "x") ? true : false`, unknown},
		{`(missing_slot == "x") ? true : true`, unknown},
		{`true ? true : nonexistent`, triTrue},
		{`false ? nonexistent : false`, triFalse},
		{`started_at == "2026-01-01T00:00:00Z"`, triTrue},
		{`started_at < "2026-01-01T00:00:01Z"`, triTrue},
		{`9007199254740993 > 9007199254740992`, triTrue},
		{`"red" != "blue"`, triTrue},
		{`true == false`, triFalse},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			got, err := replay.EvalTriBool(parseExpression(t, tc.expr), vars, replay.EvalContext{})
			pendingEvaluator(t)
			if err != nil || got != tc.want {
				t.Fatalf("%s = (%v, %v), want (%v, nil)", tc.expr, got, err, tc.want)
			}
		})
	}
	t.Run("RejectNonBoolean", func(t *testing.T) {
		_, err := replay.EvalTriBool(parseExpression(t, `42`), vars, replay.EvalContext{})
		pendingEvaluator(t)
		if err == nil {
			t.Fatal("non-boolean expression succeeded")
		}
	})
}

func parseExpression(t *testing.T, src string) hclsyntax.Expression {
	t.Helper()
	expr, diags := hclsyntax.ParseExpression([]byte(src), "eval-test.nerv.hcl", hcl.InitialPos)
	if diags.HasErrors() {
		t.Fatalf("invalid fixture expression %q: %s", src, diags)
	}
	return expr
}

func testMergeSlots(t *testing.T) {
	t.Parallel()
	ev := evaluator(t, &lang.CompiledPlan{Gates: []lang.PlanGateNode{{
		Address: orderGate, Name: "supplier_order",
		OnSlots: []lang.PlanGateOnSlot{
			{Name: "delay_mail", KeyExpr: `self.event.id`}, {Name: "reship_mail", KeyExpr: `self.event.id`},
			{Name: "carrier_track", KeyExpr: `self.event.id`}, {Name: "warehouse_grn", KeyExpr: `self.event.id`},
		},
		Merge: map[string]string{
			"a_latest":   `(max_time(on.delay_mail.at, on.reship_mail.at, on.carrier_track.at))`,
			"b_earliest": `min_time(on.delay_mail.at, on.reship_mail.at, on.carrier_track.at)`,
			"c_high":     `max(on.delay_mail.count, on.reship_mail.count, on.carrier_track.count)`,
			"d_low":      `min(on.delay_mail.count, on.reship_mail.count, on.carrier_track.count)`,
			"e_refs":     `set_union(on.delay_mail.artifact_ref, on.reship_mail.artifact_ref, on.carrier_track.artifact_ref, on.warehouse_grn.artifact_ref)`,
			"f_status":   `latest_by_revision(on.carrier_track.rev, on.carrier_track.status)`,
		},
	}}})
	inputs := map[string]map[string]any{
		"delay_mail":  {"at": "2026-01-01T08:00:00+08:00", "count": 4, "artifact_ref": "z"},
		"reship_mail": {"at": "2026-01-01T00:01:00Z", "count": 12, "artifact_ref": []any{"a", "z"}},
		"carrier_track": {"at": "2026-01-01T00:00:30Z", "count": -2, "artifact_ref": "b",
			"rev": int64(9007199254740993), "status": map[string]any{"z": true, "id": int64(9007199254740995)}},
		"warehouse_grn": {"artifact_ref": "c"},
	}
	for _, tc := range []struct {
		name  string
		slots map[string]map[string]any
		want  []gatedomain.SlotObservation
	}{
		{"NoneArrived", nil, nil},
		{"OnlyDelayMail", map[string]map[string]any{"delay_mail": inputs["delay_mail"]}, []gatedomain.SlotObservation{
			{Slot: "a_latest", Op: gatedomain.OpMaxTime, TimeVal: utc(0)},
			{Slot: "b_earliest", Op: gatedomain.OpMinTime, TimeVal: utc(0)},
			{Slot: "c_high", Op: gatedomain.OpMaxNumber, NumVal: ptr(4.0)},
			{Slot: "d_low", Op: gatedomain.OpMinNumber, NumVal: ptr(4.0)},
			{Slot: "e_refs", Op: gatedomain.OpSetUnion, SetItems: []string{"z"}},
		}},
		{"AllArrived", inputs, []gatedomain.SlotObservation{
			{Slot: "a_latest", Op: gatedomain.OpMaxTime, TimeVal: utc(60)},
			{Slot: "b_earliest", Op: gatedomain.OpMinTime, TimeVal: utc(0)},
			{Slot: "c_high", Op: gatedomain.OpMaxNumber, NumVal: ptr(12.0)},
			{Slot: "d_low", Op: gatedomain.OpMinNumber, NumVal: ptr(-2.0)},
			{Slot: "e_refs", Op: gatedomain.OpSetUnion, SetItems: []string{"a", "b", "c", "z"}},
			{Slot: "f_status", Op: gatedomain.OpLatestByRevision, Rev: 9007199254740993, ValueJSON: []byte(`{"id":9007199254740995,"z":true}`)},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ev.EvalGateObservations(orderGate, replay.EvalContext{OnSlot: tc.slots})
			pendingEvaluator(t)
			if err != nil || !slices.EqualFunc(got, tc.want, equalObservation) {
				t.Fatalf("observations = %+v (err %v), want %+v", got, err, tc.want)
			}
		})
	}
	for _, rev := range []int64{-1, 0} {
		t.Run(fmt.Sprintf("Revision%d", rev), func(t *testing.T) {
			slots := map[string]map[string]any{"carrier_track": maps.Clone(inputs["carrier_track"])}
			slots["carrier_track"]["rev"] = rev
			got, err := ev.EvalGateObservations(orderGate, replay.EvalContext{OnSlot: slots})
			pendingEvaluator(t)
			if rev < 0 {
				if err == nil {
					t.Fatal("negative revision accepted")
				}
			} else if err != nil || len(got) != 6 || got[5].Op != gatedomain.OpLatestByRevision || got[5].Rev != 0 {
				t.Fatalf("expected revision zero to be observed: %+v (%v)", got, err)
			}
		})
	}
}

func equalObservation(got, want gatedomain.SlotObservation) bool {
	// Set order on an observation is immaterial; the gate domain canonicalizes the set.
	return got.Slot == want.Slot && got.Op == want.Op && got.Rev == want.Rev &&
		reflect.DeepEqual(got.NumVal, want.NumVal) &&
		((got.TimeVal == nil && want.TimeVal == nil) || (got.TimeVal != nil && want.TimeVal != nil && got.TimeVal.Equal(*want.TimeVal))) &&
		slices.Equal(sortedCopy(got.SetItems), sortedCopy(want.SetItems)) && slices.Equal(got.ValueJSON, want.ValueJSON)
}

func sortedCopy(items []string) []string {
	cp := slices.Clone(items)
	slices.Sort(cp)
	return cp
}

func ptr[T any](value T) *T { return &value }

func utc(seconds int) *time.Time {
	return ptr(time.Date(2026, time.January, 1, 0, 0, seconds, 0, time.UTC))
}

func testDerived(t *testing.T) {
	t.Parallel()
	plan := &lang.CompiledPlan{
		Locals: map[string]string{"a_limit": `local.z_limit`, "z_limit": `"2026-01-01T00:00:30Z"`},
		Gates: []lang.PlanGateNode{{Address: orderGate, Name: "supplier_order",
			Merge: map[string]string{"delay_at": `max_time(on.delay_mail.at)`, "reship_at": `max_time(on.reship_mail.at)`,
				"labels": `set_union(on.delay_mail.labels)`, "receipt_at": `max_time(on.warehouse_grn.at)`},
			Derived: map[string]string{
				"a_ready":            `z_recent && has_label`,
				"has_label":          `contains(labels, "非关键路径")`,
				"latest_incident_at": `max_time(delay_at, reship_at)`,
				"resolved":           `latest_incident_at != null && receipt_at != null && receipt_at >= latest_incident_at`,
				"z_recent":           `latest_incident_at != null && latest_incident_at >= local.a_limit`,
			},
			GC: &lang.PlanGateGC{WhenExpr: `resolved`, IdleForNS: int64(time.Hour)},
		}},
	}
	var errors []error
	derive := evaluator(t, plan).BuildGateDerivedFunc(orderGate, replay.EvalContext{}, func(err error) { errors = append(errors, err) })
	if derive == nil {
		t.Fatal("no derived function")
	}
	init := gatedomain.GateState{}
	open, _ := apply(t, init, derive, 120, gatedomain.SlotObservation{Slot: "delay_at", Op: gatedomain.OpMaxTime, TimeVal: utc(40)})
	ready, edges := apply(t, open, derive, 121,
		gatedomain.SlotObservation{Slot: "reship_at", Op: gatedomain.OpMaxTime, TimeVal: utc(20)},
		gatedomain.SlotObservation{Slot: "labels", Op: gatedomain.OpSetUnion, SetItems: []string{"非关键路径"}},
	)
	closed, closedEdges := apply(t, ready, derive, 122, gatedomain.SlotObservation{Slot: "receipt_at", Op: gatedomain.OpMaxTime, TimeVal: utc(50)})
	if open.Slots["delay_at"].TimeVal == nil || closed.Slots["receipt_at"].TimeVal == nil {
		t.Fatal("fixture slots did not reach the domain reducer")
	}
	pendingEvaluator(t)
	if len(errors) != 0 {
		t.Fatalf("valid derivation reported errors: %v", errors)
	}
	assertPins(t, open.Pins, map[string]gatedomain.TriBool{"a_ready": unknown, "has_label": unknown, "resolved": triFalse, "z_recent": triTrue})
	assertPins(t, ready.Pins, map[string]gatedomain.TriBool{"a_ready": triTrue, "has_label": triTrue, "resolved": triFalse, "z_recent": triTrue})
	assertPins(t, closed.Pins, map[string]gatedomain.TriBool{"a_ready": triTrue, "has_label": triTrue, "resolved": triTrue, "z_recent": triTrue})
	if !slices.Equal(edges.Rising, []string{"a_ready", "has_label"}) || !slices.Equal(closedEdges.Rising, []string{"resolved"}) {
		t.Errorf("unexpected rising pins: ready=%v closed=%v", edges.Rising, closedEdges.Rising)
	}
	if open.ResolvedAt != nil || ready.ResolvedAt != nil || closed.ResolvedAt == nil || !closed.ResolvedAt.Equal(*utc(122)) {
		t.Errorf("wrong GC timestamps: open=%v ready=%v closed=%v", open.ResolvedAt, ready.ResolvedAt, closed.ResolvedAt)
	}
}

func apply(t *testing.T, old gatedomain.GateState, derive gatedomain.DerivedFunc, at int, obs ...gatedomain.SlotObservation) (gatedomain.GateState, gatedomain.ApplyResult) {
	t.Helper()
	next, edges, err := gatedomain.ApplyObservations(old, obs, derive, *utc(at))
	if err != nil {
		t.Fatalf("apply domain observations: %v", err)
	}
	return next, edges
}

func assertPins(t *testing.T, got, want map[string]gatedomain.TriBool) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("pins = %v, want %v", got, want)
	}
}

func testDerivedFailure(t *testing.T) {
	t.Parallel()
	ev := evaluator(t, &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, Name: "supplier_order",
		Merge: map[string]string{"delay_at": `max_time(on.delay_mail.at)`},
		Derived: map[string]string{
			"a_ready":  `delay_at != null`,
			"b_stable": `a_ready && true`,
			"z_broken": `b_stable && (delay_at >= "2026-01-01T00:01:00Z" ? score_above("bad value", 0) : false)`,
		},
		GC: &lang.PlanGateGC{WhenExpr: `b_stable`},
	}}})
	var errors []error
	derive := ev.BuildGateDerivedFunc(orderGate, replay.EvalContext{}, func(err error) { errors = append(errors, err) })
	goodObs := gatedomain.SlotObservation{Slot: "delay_at", Op: gatedomain.OpMaxTime, TimeVal: utc(30)}
	badObs := gatedomain.SlotObservation{Slot: "delay_at", Op: gatedomain.OpMaxTime, TimeVal: utc(60)}
	good, _ := apply(t, gatedomain.GateState{}, derive, 121, goodObs)
	failed, edges := apply(t, good, derive, 122, badObs)
	degraded := ev.BuildGateDerivedFunc(orderGate, replay.EvalContext{}, nil)(failed.Slots)
	recovered := derive(good.Slots)
	pendingEvaluator(t)
	validPins := map[string]gatedomain.TriBool{"a_ready": triTrue, "b_stable": triTrue, "z_broken": triFalse}
	failedPins := map[string]gatedomain.TriBool{"a_ready": unknown, "b_stable": unknown, "z_broken": unknown}
	assertPins(t, good.Pins, validPins)
	assertPins(t, failed.Pins, failedPins)
	assertPins(t, degraded.Pins, failedPins)
	assertPins(t, recovered.Pins, validPins)
	if len(errors) != 1 || errors[0] == nil {
		t.Errorf("onErr calls = %v, want one non-nil error", errors)
	}
	if good.ResolvedAt == nil || failed.ResolvedAt != nil || degraded.GCWhen != unknown || recovered.GCWhen != triTrue {
		t.Errorf("GC did not fail closed and recover: before=%v after=%v direct=%v recovered=%v", good.ResolvedAt, failed.ResolvedAt, degraded.GCWhen, recovered.GCWhen)
	}
	if len(edges.Rising) != 0 || !slices.Equal(edges.Falling, []string{"a_ready", "b_stable"}) {
		t.Errorf("degraded edges = %+v", edges)
	}
}

func testGateAddresses(t *testing.T) {
	t.Parallel()
	ev := evaluator(t, &lang.CompiledPlan{
		Timeouts: []lang.PlanTimeoutNode{{Address: timeoutAddr, WhileExpr: `gate.pr_auto_merge.ready && gate.issue_tracker[123].open`}},
		Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, WhenExpr: `gate.pr_auto_merge.ready && !gate.issue_tracker[124].open`,
			Attrs: map[string]string{"matches": `gate.pr_auto_merge.issue_number == 42 && gate.issue_tracker[123].issue_number == 9007199254740993`},
		}},
	})
	gates := map[string]map[string]replay.GateSnapshot{
		mergeGate: {
			"123": {Pins: map[string]gatedomain.TriBool{"ready": triTrue}, Slots: map[string]gatedomain.SlotState{
				"issue_number": {Op: gatedomain.OpMaxNumber, NumVal: ptr(42.0)},
			}},
			"124": {Pins: map[string]gatedomain.TriBool{"ready": triFalse}, Slots: map[string]gatedomain.SlotState{
				"issue_number": {Op: gatedomain.OpMaxNumber, NumVal: ptr(43.0)},
			}},
		},
		issueGate: {
			"123": {Pins: map[string]gatedomain.TriBool{"open": triTrue}, Slots: map[string]gatedomain.SlotState{
				"issue_number": {Op: gatedomain.OpLatestByRevision, HasRev: true, Rev: 1, ValueJSON: []byte(`9007199254740993`)},
			}},
			"124": {Pins: map[string]gatedomain.TriBool{"open": triFalse}},
		},
	}
	for _, tc := range []struct {
		name, bound, key string
		want             bool
	}{
		{"AddressBinding", mergeGate, "123", true},
		{"NameBinding", "pr_auto_merge", "123", true},
		{"DifferentKey", mergeGate, "124", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := replay.EvalContext{SelfKey: tc.key, BoundGate: tc.bound, Gates: gates}
			before, beforeErr := ev.EvalTimeoutWhile(timeoutAddr, ctx)
			when, whenErr := ev.EvalReflexWhen(reflexAddr, ctx)
			attrs, attrsErr := ev.EvalReflexAttrs(reflexAddr, ctx)
			after, afterErr := ev.EvalTimeoutWhile(timeoutAddr, ctx)
			pendingEvaluator(t)
			if beforeErr != nil || whenErr != nil || attrsErr != nil || afterErr != nil {
				t.Fatalf("evaluation errors: while=%v when=%v attrs=%v repeat=%v", beforeErr, whenErr, attrsErr, afterErr)
			}
			if before != tc.want || when != tc.want || attrs["matches"] != tc.want || after != tc.want {
				t.Fatalf("while=%t, when=%t, attrs=%v, repeated while=%t, want %t throughout", before, when, attrs, after, tc.want)
			}
		})
	}
}

func testEdges(t *testing.T) {
	t.Parallel()
	const fallAddr = "reflex.fixture_notify.fall"
	const changeAddr = "reflex.fixture_notify.change"
	ev := evaluator(t, &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{
		{Address: reflexAddr, WhenExpr: `rising(gate.pr_auto_merge.ready)`},
		{Address: fallAddr, WhenExpr: `falling(gate.pr_auto_merge.ready)`},
		{Address: changeAddr, WhenExpr: `changed(gate.pr_auto_merge.head)`},
	}})
	for _, tc := range []struct {
		name     string
		snapshot replay.GateSnapshot
		override map[string]bool
		want     [3]bool
	}{
		{name: "SteadyTrue", snapshot: replay.GateSnapshot{Pins: map[string]gatedomain.TriBool{"ready": triTrue}, Rising: map[string]bool{"other": true}}},
		{name: "Rising", snapshot: replay.GateSnapshot{Pins: map[string]gatedomain.TriBool{"ready": triTrue}, Rising: map[string]bool{"ready": true}}, want: [3]bool{true, false, false}},
		{name: "FallingAndChanged", snapshot: replay.GateSnapshot{Pins: map[string]gatedomain.TriBool{"ready": triFalse}, Falling: map[string]bool{"ready": true}, Changed: map[string]bool{"head": true}}, want: [3]bool{false, true, true}},
		{name: "ExplicitFalseOverridesTrue", snapshot: replay.GateSnapshot{Pins: map[string]gatedomain.TriBool{"ready": triTrue}, Rising: map[string]bool{"ready": true}},
			override: map[string]bool{"rising:gate.pr_auto_merge.ready": false, "falling:gate.pr_auto_merge.ready": true}, want: [3]bool{false, true, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := tc.snapshot
			snapshot.Slots = map[string]gatedomain.SlotState{"head": {Op: gatedomain.OpLatestByRevision, HasRev: true, Rev: 1, ValueJSON: []byte(`"commit-head"`)}}
			ctx := replay.EvalContext{SelfKey: "active", BoundGate: mergeGate, EdgeMatch: tc.override, Gates: map[string]map[string]replay.GateSnapshot{
				mergeGate: {"active": snapshot, "other-instance": {Rising: map[string]bool{"ready": true}}},
			}}
			rise, riseErr := ev.EvalReflexWhen(reflexAddr, ctx)
			fall, fallErr := ev.EvalReflexWhen(fallAddr, ctx)
			change, changeErr := ev.EvalReflexWhen(changeAddr, ctx)
			pendingEvaluator(t)
			if got := [3]bool{rise, fall, change}; got != tc.want || riseErr != nil || fallErr != nil || changeErr != nil {
				t.Fatalf("edges = %v (errors %v, %v, %v), want %v", got, riseErr, fallErr, changeErr, tc.want)
			}
		})
	}
}

func testEventPrivacy(t *testing.T) {
	t.Parallel()
	ev := evaluator(t, &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, Attrs: map[string]string{
		"encoded": `jsonencode(self.event)`,
		"hidden":  `!can(self.event.ingested_at) && !can(self.event.items[0].ingested_at) && !can(self.event.nested.ingested_at)`,
	}}}})
	fixture := func() map[string]any {
		return map[string]any{
			"ingested_at": "audit-top", "observed_at": "2026-01-01T00:00:00Z",
			"nested": map[string]any{"ingested_at": "audit-map", "label": "保留"},
			"items":  []any{map[string]any{"ingested_at": "audit-list", "keep": true}},
		}
	}
	event := fixture()
	got, err := ev.EvalReflexAttrs(reflexAddr, replay.EvalContext{SelfEvent: event})
	if !reflect.DeepEqual(event, fixture()) {
		t.Fatalf("caller event mutated: %#v", event)
	}
	pendingEvaluator(t)
	if err != nil || got["hidden"] != true {
		t.Fatalf("audit field still accessible: %v (%v)", got, err)
	}
	encoded, ok := got["encoded"].(string)
	if !ok {
		t.Fatalf("expected serialized event, got %v", got)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatalf("decode evaluated event: %v", err)
	}
	want := map[string]any{"observed_at": "2026-01-01T00:00:00Z", "nested": map[string]any{"label": "保留"},
		"items": []any{map[string]any{"keep": true}}}
	if !reflect.DeepEqual(decoded, want) {
		t.Errorf("filtered event = %#v, want %#v", decoded, want)
	}
}

func testRequireDigests(t *testing.T) {
	t.Parallel()
	const defaultAddr = "reflex.fixture_notify.default"
	const digestOnlyAddr = "reflex.fixture_notify.digest_only"
	const expr = "gate.pr_auto_merge.evidence"
	const sibling = "gate.pr_auto_merge.secondary"
	ev := evaluator(t, &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{
		{Address: defaultAddr},
		{Address: digestOnlyAddr, Require: &lang.PlanRequireSpec{Unchanged: []string{sibling}}},
		{Address: reflexAddr, Require: &lang.PlanRequireSpec{Condition: `gate.pr_auto_merge.ready`, Unchanged: []string{"  " + expr + "\n", sibling}}},
	}})
	ctx := func(ready gatedomain.TriBool, evidence string) replay.EvalContext {
		return replay.EvalContext{SelfKey: "same-key", BoundGate: mergeGate, Gates: map[string]map[string]replay.GateSnapshot{
			mergeGate: {"same-key": {Pins: map[string]gatedomain.TriBool{"ready": ready}, Slots: map[string]gatedomain.SlotState{
				"evidence":  {Op: gatedomain.OpLatestByRevision, HasRev: true, Rev: 7, ValueJSON: []byte(evidence)},
				"secondary": {Op: gatedomain.OpLatestByRevision, HasRev: true, Rev: 8, ValueJSON: []byte(`"retain"`)},
			}}},
		}}
	}
	const evidence = `{"z":true, "id":9007199254740993}`
	const nextEvidence = `{"z":true, "id":9007199254740992}`
	before := ctx(triTrue, evidence)
	allow, digests, err := ev.EvalReflexRequire(reflexAddr, before)
	equal, reordered, reorderErr := ev.EvalReflexRequire(reflexAddr, ctx(triTrue, `{"id":9007199254740993,"z":true}`))
	falseMet, stable, falseErr := ev.EvalReflexRequire(reflexAddr, ctx(triFalse, evidence))
	trueMet, evidenceOnly, evidenceErr := ev.EvalReflexRequire(reflexAddr, ctx(triTrue, nextEvidence))
	deny, changed, changedErr := ev.EvalReflexRequire(reflexAddr, ctx(unknown, nextEvidence))
	defaultOK, emptyDigests, defaultErr := ev.EvalReflexRequire(defaultAddr, replay.EvalContext{})
	digestOnlyOK, onlyDigests, onlyErr := ev.EvalReflexRequire(digestOnlyAddr, before)
	pendingEvaluator(t)
	fixed := sha256JSON(`"retain"`)
	want := map[string]string{expr: sha256JSON(`{"id":9007199254740993,"z":true}`), sibling: fixed}
	changedWant := map[string]string{expr: sha256JSON(`{"id":9007199254740992,"z":true}`), sibling: fixed}
	if falseErr != nil || falseMet || !maps.Equal(stable, want) {
		t.Errorf("only ready changed: got (%t, %v, %v), want (false, %v, nil)", falseMet, stable, falseErr, want)
	}
	if evidenceErr != nil || !trueMet || !maps.Equal(evidenceOnly, changedWant) {
		t.Errorf("only evidence changed: got (%t, %v, %v), want (true, %v, nil)", trueMet, evidenceOnly, evidenceErr, changedWant)
	}
	if err != nil || reorderErr != nil || changedErr != nil || defaultErr != nil || onlyErr != nil {
		t.Fatalf("require errors: %v / %v / %v / %v / %v", err, reorderErr, changedErr, defaultErr, onlyErr)
	}
	if !allow || !equal || deny || !defaultOK || !digestOnlyOK || emptyDigests == nil || len(emptyDigests) != 0 {
		t.Errorf("require conditions: valid=%t reordered=%t unknown=%t default=%t (%v) explicit-empty=%t", allow, equal, deny, defaultOK, emptyDigests, digestOnlyOK)
	}
	if !maps.Equal(digests, want) || !maps.Equal(reordered, want) || !maps.Equal(changed, changedWant) || !maps.Equal(onlyDigests, map[string]string{sibling: fixed}) {
		t.Errorf("digests: first=%v reordered=%v changed=%v only=%v, want %v and changed %v", digests, reordered, changed, onlyDigests, want, changedWant)
	}
}

func sha256JSON(canonical string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(canonical)))
}

func testPlanArchive(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const source = `
signal "fixture_event" "incoming" {}
locals { expected = "工单/42" }
gate "archived" {
  key_by = string
  on "incoming" {
    from = signal.fixture_event.incoming
    key  = self.event.id
    when = self.event.id == local.expected
  }
  merge { newest = max(on.incoming.count) }
  derived { ready = newest >= 2 }
}
timeout "archived" {
  while = gate.archived.ready
  after = "1h"
}
`
	reg := lang.NewSchemaRegistry()
	if err := reg.Register(lang.BlockSchema{Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_event", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "count": cty.Number},
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.nerv.hcl"), []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile fixture: plan=%v diags=%v err=%v", plan, diags, err)
	}
	path := filepath.Join(dir, "rules.nervplan")
	if err := lang.WritePlan(path, plan); err != nil {
		t.Fatal(err)
	}
	loaded, err := lang.LoadPlan(path)
	if err != nil || loaded == nil {
		t.Fatalf("load archive: %v", err)
	}
	if loaded.PlanRevision == "" || !reflect.DeepEqual(loaded, plan) || len(loaded.Gates) != 1 || len(loaded.Timeouts) != 1 {
		t.Fatalf("archive did not preserve the complete compiled fixture: %+v", loaded)
	}
	ev := evaluator(t, loaded)
	const addr, key = "gate.archived", "工单/42"
	ctx := replay.EvalContext{SelfEvent: map[string]any{"id": key}, OnSlot: map[string]map[string]any{"incoming": {"count": 3}}}
	gotKey, keyErr := ev.EvalSlotKey(addr, "incoming", ctx)
	allowed, allowErr := ev.EvalSlotWhen(addr, "incoming", ctx)
	obs, obsErr := ev.EvalGateObservations(addr, ctx)
	state, _ := apply(t, gatedomain.GateState{}, ev.BuildGateDerivedFunc(addr, ctx, nil), 123, obs...)
	when, whenErr := ev.EvalTimeoutWhile("timeout.archived", replay.EvalContext{SelfKey: key, BoundGate: addr,
		Gates: map[string]map[string]replay.GateSnapshot{addr: {key: {Pins: state.Pins, Slots: state.Slots}}},
	})
	rejected, rejectErr := ev.EvalSlotWhen(addr, "incoming", replay.EvalContext{SelfEvent: map[string]any{"id": "other"}})
	pendingEvaluator(t)
	if keyErr != nil || allowErr != nil || obsErr != nil || whenErr != nil || rejectErr != nil {
		t.Fatalf("archive evaluator errors: %v / %v / %v / %v / %v", keyErr, allowErr, obsErr, whenErr, rejectErr)
	}
	if gotKey != key || !allowed || rejected || !when || !maps.Equal(state.Pins, map[string]gatedomain.TriBool{"ready": triTrue}) {
		t.Errorf("archived rule: key=%q allowed=%t rejected=%t while=%t pins=%v", gotKey, allowed, rejected, when, state.Pins)
	}
}

func TestNewExprEvaluator_RejectsInvalidPlans(t *testing.T) {
	t.Parallel()
	withMerge := func(src string) *lang.CompiledPlan {
		return &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, Merge: map[string]string{"count": src}}}}
	}
	for _, tc := range []struct {
		name string
		plan *lang.CompiledPlan
	}{
		{"Nil", nil},
		{"LocalCycle", &lang.CompiledPlan{Locals: map[string]string{"a": `local.b`, "b": `local.a`}}},
		{"DerivedCycle", &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, Derived: map[string]string{"a": `b`, "b": `a`}}}}},
		{"MergeNotACall", withMerge(`on.input.count`)},
		{"UnapprovedMerge", withMerge(`contains([], "x")`)},
		{"MissingMergeArgs", withMerge(`(max())`)},
		{"MissingRevisionValue", withMerge(`latest_by_revision(1)`)},
		{"ExtraRevisionArg", withMerge(`latest_by_revision(1, {}, {})`)},
		{"MalformedLocal", &lang.CompiledPlan{Locals: map[string]string{"bad": `(`}}},
		{"MalformedDerived", &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, Derived: map[string]string{"bad": `(`}}}}},
		{"MalformedGC", &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, GC: &lang.PlanGateGC{WhenExpr: `(`}}}}},
		{"MalformedSlotKey", &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, OnSlots: []lang.PlanGateOnSlot{{Name: "a", KeyExpr: `(`}}}}}},
		{"MalformedSlotWhen", &lang.CompiledPlan{Gates: []lang.PlanGateNode{{Address: orderGate, OnSlots: []lang.PlanGateOnSlot{{Name: "a", KeyExpr: `"key"`, WhenExpr: `(`}}}}}},
		{"MalformedTimeout", &lang.CompiledPlan{Timeouts: []lang.PlanTimeoutNode{{Address: timeoutAddr, WhileExpr: `(`}}}},
		{"MalformedReflexWhen", &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, WhenExpr: `(`}}}},
		{"MalformedRequireCondition", &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, Require: &lang.PlanRequireSpec{Condition: `(`}}}}},
		{"MalformedRequireUnchanged", &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, Require: &lang.PlanRequireSpec{Unchanged: []string{`(`}}}}}},
		{"MalformedReflexAttr", &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, Attrs: map[string]string{"bad": `(`}}}}},
		{"MalformedRetireWhen", &lang.CompiledPlan{RetireRules: []lang.PlanRetireRule{{WhenExpr: `(`}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := replay.NewExprEvaluator(tc.plan)
			pendingEvaluator(t)
			if err == nil || ev != nil {
				t.Fatalf("invalid plan was not rejected: evaluator=%v, err=%v", ev, err)
			}
		})
	}
}

func TestExprEvaluator_EntryPoints(t *testing.T) {
	t.Parallel()
	const defaultReflex = "reflex.fixture_notify.default"
	ev := evaluator(t, &lang.CompiledPlan{
		Gates: []lang.PlanGateNode{{Address: orderGate, OnSlots: []lang.PlanGateOnSlot{
			{Name: "default", KeyExpr: `self.event.id`}, {Name: "filtered", KeyExpr: `self.event.id`, WhenExpr: `self.event.allowed`},
		}}},
		Timeouts:    []lang.PlanTimeoutNode{{Address: timeoutAddr, WhileExpr: `self.event.allowed`}},
		Reflexes:    []lang.PlanExternalNode{{Address: reflexAddr, WhenExpr: `self.event.allowed`}, {Address: defaultReflex}},
		RetireRules: []lang.PlanRetireRule{{Reason: "default"}, {Reason: "filtered", WhenExpr: `self.event.allowed`}},
	})
	t.Run("Keys", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			key     any
			want    string
			invalid bool
		}{
			{"Text", "工单/42", "工单/42", false},
			{"ExactInteger", int64(9007199254740993), "9007199254740993", false},
			{"Zero", 0, "0", false},
			{"Whitespace", " \t\n", "", true},
			{"Null", nil, "", true},
			{"Bool", true, "", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := ev.EvalSlotKey(orderGate, "default", replay.EvalContext{SelfEvent: map[string]any{"id": tc.key}})
				pendingEvaluator(t)
				if (err != nil) != tc.invalid || (!tc.invalid && got != tc.want) {
					t.Fatalf("key = %q (%v), want %q, invalid=%t", got, err, tc.want, tc.invalid)
				}
			})
		}
	})
	for _, tc := range []struct {
		name    string
		allowed any
		want    bool
	}{{"True", true, true}, {"False", false, false}, {"Unknown", nil, false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := replay.EvalContext{SelfEvent: map[string]any{"allowed": tc.allowed}}
			gotDefaultSlot, errDefaultSlot := ev.EvalSlotWhen(orderGate, "default", ctx)
			gotDefaultReflex, errDefaultReflex := ev.EvalReflexWhen(defaultReflex, ctx)
			gotDefaultRetire, errDefaultRetire := ev.EvalRetireWhen(0, ctx)
			gotSlot, errSlot := ev.EvalSlotWhen(orderGate, "filtered", ctx)
			gotReflex, errReflex := ev.EvalReflexWhen(reflexAddr, ctx)
			gotTimeout, errTimeout := ev.EvalTimeoutWhile(timeoutAddr, ctx)
			gotRetire, errRetire := ev.EvalRetireWhen(1, ctx)
			pendingEvaluator(t)
			for _, err := range []error{errDefaultSlot, errDefaultReflex, errDefaultRetire, errSlot, errReflex, errTimeout, errRetire} {
				if err != nil {
					t.Fatalf("predicate returned error: %v", err)
				}
			}
			if !gotDefaultSlot || !gotDefaultReflex || !gotDefaultRetire {
				t.Error("empty predicates must allow by default")
			}
			if gotSlot != tc.want || gotReflex != tc.want || gotTimeout != tc.want || gotRetire != tc.want {
				t.Errorf("slot=%t reflex=%t timeout=%t retire=%t, want %t throughout", gotSlot, gotReflex, gotTimeout, gotRetire, tc.want)
			}
		})
	}
	t.Run("RetireBoundsAndNoGC", func(t *testing.T) {
		_, low := ev.EvalRetireWhen(-1, replay.EvalContext{})
		_, high := ev.EvalRetireWhen(2, replay.EvalContext{})
		result := ev.BuildGateDerivedFunc(orderGate, replay.EvalContext{}, nil)(nil)
		pendingEvaluator(t)
		if low == nil || high == nil {
			t.Errorf("out-of-range retire accepted: low=%v high=%v", low, high)
		}
		if result.GCWhen != triFalse {
			t.Errorf("absent GC condition = %v, want TriFalse", result.GCWhen)
		}
	})
}

func TestExprEvaluator_Builtins(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, expr string
		want       bool
	}{
		{"ProbAbove", `prob_above(self.result.prob, 0.8)`, true},
		{"ProbBoundary", `prob_above(self.result.prob, 0.875)`, false},
		{"BandNo", `band_noul(0.1, 0.2, 0.8) == "no"`, true},
		{"BandYes", `band_noul(0.9, 0.2, 0.8) == "yes"`, true},
		{"BandUncertain", `band_noul(0.5, 0.2, 0.8) == "uncertain"`, true},
		{"MatchCase", `match_answer(self.result.classifier, {min_prob = 0.7}, {ready = "proceed", uncertain = "hold"}) == "proceed"`, true},
		{"MatchBelowMinimum", `match_answer(self.result.classifier, {min_prob = 0.9}, {ready = "proceed", uncertain = "hold"}) == "hold"`, true},
		{"MatchMissingCase", `match_answer({class = "other", prob = 1}, {}, {ready = "proceed", uncertain = "hold"}) == "hold"`, true},
		{"ScoreAbove", `score_above(self.result.score, 20)`, true},
		{"ScoreBelow", `score_above(self.result.score, 30)`, false},
		{"RegexAndCan", `can(regex("^order-[0-9]+$", self.event.label)) && !can(regex("^PR-", self.event.label))`, true},
		{"FiniteExtrema", `max(null, -3, 7) == 7 && min(null, -3, 7) == -3`, true},
		{"TimeExtrema", `max_time(null, "2026-01-01T08:00:00+08:00", "2026-01-01T00:01:00Z") == "2026-01-01T00:01:00Z" && min_time(null, "2026-01-01T08:00:00+08:00", "2026-01-01T00:01:00Z") == "2026-01-01T00:00:00Z"`, true},
		{"NullExtrema", `max(null, null) == null && min(null) == null && max_time(null) == null && min_time(null, null) == null`, true},
		{"SetUnion", `contains(set_union(null, "x", ["y", "x"]), "y") && !contains(set_union(null), "x")`, true},
		{"NullContainsIsUnknown", `!contains(null, "x")`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := evaluator(t, &lang.CompiledPlan{Reflexes: []lang.PlanExternalNode{{Address: reflexAddr, WhenExpr: tc.expr}}})
			got, err := ev.EvalReflexWhen(reflexAddr, replay.EvalContext{
				SelfEvent:  map[string]any{"label": "order-42"},
				SelfResult: map[string]any{"prob": json.Number("0.875"), "score": 23, "classifier": map[string]any{"class": "ready", "prob": 0.8}},
			})
			pendingEvaluator(t)
			if err != nil || got != tc.want {
				t.Fatalf("%s = %t (%v), want %t", tc.expr, got, err, tc.want)
			}
		})
	}
}
