// Probe 1: Sibling-method interference — Kleene laws, lattice op isolation, and clone independence.
// Probe 2: Key/quota collisions — set-union dedupe, multi-slot isolation, and revision keying.
// Probe 3: Weak oracles — exact DeepEqual convergence, >53-bit JSON precision, and conflict state.
// Probe 4: Fault-rollback pollution — batch failure leaves cur untouched; conflict forces pins unknown.
// Probe 5: In-memory seam bypasses — DerivedFunc mutation isolation and duplicate-delivery idempotency.
package domain_test

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/gate/domain"
)

func TestKleeneTruthTables(t *testing.T) {
	t.Parallel()
	values := []domain.TriBool{domain.TriUnknown, domain.TriFalse, domain.TriTrue}

	notWant := map[domain.TriBool]domain.TriBool{
		domain.TriUnknown: domain.TriUnknown,
		domain.TriFalse:   domain.TriTrue,
		domain.TriTrue:    domain.TriFalse,
	}
	for _, value := range values {
		if got := domain.Not(value); got != notWant[value] {
			t.Fatalf("Not(%v) = %v, want %v", value, got, notWant[value])
		}
	}
	if got := domain.Not(domain.TriBool(42)); got != domain.TriUnknown {
		t.Fatalf("Not(invalid) = %v, want TriUnknown", got)
	}

	andWant := map[[2]domain.TriBool]domain.TriBool{
		{domain.TriFalse, domain.TriFalse}:     domain.TriFalse,
		{domain.TriFalse, domain.TriUnknown}:   domain.TriFalse,
		{domain.TriFalse, domain.TriTrue}:      domain.TriFalse,
		{domain.TriUnknown, domain.TriFalse}:   domain.TriFalse,
		{domain.TriUnknown, domain.TriUnknown}: domain.TriUnknown,
		{domain.TriUnknown, domain.TriTrue}:    domain.TriUnknown,
		{domain.TriTrue, domain.TriFalse}:      domain.TriFalse,
		{domain.TriTrue, domain.TriUnknown}:    domain.TriUnknown,
		{domain.TriTrue, domain.TriTrue}:       domain.TriTrue,
	}
	orWant := map[[2]domain.TriBool]domain.TriBool{
		{domain.TriFalse, domain.TriFalse}:     domain.TriFalse,
		{domain.TriFalse, domain.TriUnknown}:   domain.TriUnknown,
		{domain.TriFalse, domain.TriTrue}:      domain.TriTrue,
		{domain.TriUnknown, domain.TriFalse}:   domain.TriUnknown,
		{domain.TriUnknown, domain.TriUnknown}: domain.TriUnknown,
		{domain.TriUnknown, domain.TriTrue}:    domain.TriTrue,
		{domain.TriTrue, domain.TriFalse}:      domain.TriTrue,
		{domain.TriTrue, domain.TriUnknown}:    domain.TriTrue,
		{domain.TriTrue, domain.TriTrue}:       domain.TriTrue,
	}
	for _, a := range values {
		for _, b := range values {
			if got := domain.And(a, b); got != andWant[[2]domain.TriBool{a, b}] {
				t.Fatalf("And(%v, %v) = %v, want %v", a, b, got, andWant[[2]domain.TriBool{a, b}])
			}
			if got := domain.Or(a, b); got != orWant[[2]domain.TriBool{a, b}] {
				t.Fatalf("Or(%v, %v) = %v, want %v", a, b, got, orWant[[2]domain.TriBool{a, b}])
			}
			if domain.And(a, b) != domain.And(b, a) {
				t.Fatalf("And is not commutative for %v and %v", a, b)
			}
			if domain.Or(a, b) != domain.Or(b, a) {
				t.Fatalf("Or is not commutative for %v and %v", a, b)
			}
		}
		if domain.Not(domain.Not(a)) != a {
			t.Fatalf("Not(Not(%v)) != %v", a, a)
		}
	}
	if got := domain.And(domain.TriFalse, domain.TriUnknown); got != domain.TriFalse {
		t.Fatalf("And(TriFalse, TriUnknown) = %v, want TriFalse", got)
	}
	if got := domain.Or(domain.TriTrue, domain.TriUnknown); got != domain.TriTrue {
		t.Fatalf("Or(TriTrue, TriUnknown) = %v, want TriTrue", got)
	}

	t0 := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t0p, t1p := &t0, &t1
	if got := domain.TimeGTE(nil, t0p); got != domain.TriUnknown {
		t.Fatalf("TimeGTE(nil, t0) = %v, want TriUnknown", got)
	}
	if got := domain.TimeGTE(t0p, nil); got != domain.TriUnknown {
		t.Fatalf("TimeGTE(t0, nil) = %v, want TriUnknown", got)
	}
	if got := domain.TimeGTE(nil, nil); got != domain.TriUnknown {
		t.Fatalf("TimeGTE(nil, nil) = %v, want TriUnknown", got)
	}
	if got := domain.TimeGTE(t0p, t0p); got != domain.TriTrue {
		t.Fatalf("TimeGTE(t0, t0) = %v, want TriTrue", got)
	}
	if got := domain.TimeGTE(t1p, t0p); got != domain.TriTrue {
		t.Fatalf("TimeGTE(t1, t0) = %v, want TriTrue", got)
	}
	if got := domain.TimeGTE(t0p, t1p); got != domain.TriFalse {
		t.Fatalf("TimeGTE(t0, t1) = %v, want TriFalse", got)
	}

	if got := domain.TimeLT(nil, t0p); got != domain.TriUnknown {
		t.Fatalf("TimeLT(nil, t0) = %v, want TriUnknown", got)
	}
	if got := domain.TimeLT(t0p, nil); got != domain.TriUnknown {
		t.Fatalf("TimeLT(t0, nil) = %v, want TriUnknown", got)
	}
	if got := domain.TimeLT(t0p, t0p); got != domain.TriFalse {
		t.Fatalf("TimeLT(t0, t0) = %v, want TriFalse", got)
	}
	if got := domain.TimeLT(t0p, t1p); got != domain.TriTrue {
		t.Fatalf("TimeLT(t0, t1) = %v, want TriTrue", got)
	}
	if got := domain.TimeLT(t1p, t0p); got != domain.TriFalse {
		t.Fatalf("TimeLT(t1, t0) = %v, want TriFalse", got)
	}

	approved := "APPROVED"
	changesRequested := "CHANGES_REQUESTED"
	if got := domain.StrEq(nil, &approved); got != domain.TriUnknown {
		t.Fatalf("StrEq(nil, approved) = %v, want TriUnknown", got)
	}
	if got := domain.StrEq(&approved, nil); got != domain.TriUnknown {
		t.Fatalf("StrEq(approved, nil) = %v, want TriUnknown", got)
	}
	if got := domain.StrEq(&approved, &approved); got != domain.TriTrue {
		t.Fatalf("StrEq(approved, approved) = %v, want TriTrue", got)
	}
	if got := domain.StrEq(&approved, &changesRequested); got != domain.TriFalse {
		t.Fatalf("StrEq(approved, changes) = %v, want TriFalse", got)
	}
}

func TestLatticeAlgebraLaws(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t1.Add(time.Hour)
	zero := 0.0
	negZero := math.Copysign(0, -1)
	onePointFive := 1.5
	minusTwoPointTwoFive := -2.25
	threePointSevenFive := 3.75

	cases := []struct {
		name  string
		obs   [3]domain.SlotObservation
		check func(t *testing.T, got domain.SlotState)
	}{
		{
			name: "max_time",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpMaxTime, TimeVal: &t1},
				{Slot: "slot", Op: domain.OpMaxTime, TimeVal: &t2},
				{Slot: "slot", Op: domain.OpMaxTime, TimeVal: &t0},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				if got.Op != domain.OpMaxTime || got.TimeVal == nil || !got.TimeVal.Equal(t2) {
					t.Fatalf("max_time result = %#v, want %v", got, t2)
				}
			},
		},
		{
			name: "min_time",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpMinTime, TimeVal: &t1},
				{Slot: "slot", Op: domain.OpMinTime, TimeVal: &t0},
				{Slot: "slot", Op: domain.OpMinTime, TimeVal: &t2},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				if got.Op != domain.OpMinTime || got.TimeVal == nil || !got.TimeVal.Equal(t0) {
					t.Fatalf("min_time result = %#v, want %v", got, t0)
				}
			},
		},
		{
			name: "max_number",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpMaxNumber, NumVal: &onePointFive},
				{Slot: "slot", Op: domain.OpMaxNumber, NumVal: &threePointSevenFive},
				{Slot: "slot", Op: domain.OpMaxNumber, NumVal: &minusTwoPointTwoFive},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				if got.Op != domain.OpMaxNumber || got.NumVal == nil || *got.NumVal != threePointSevenFive {
					t.Fatalf("max_number result = %#v, want %v", got, threePointSevenFive)
				}
			},
		},
		{
			name: "min_number",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpMinNumber, NumVal: &onePointFive},
				{Slot: "slot", Op: domain.OpMinNumber, NumVal: &minusTwoPointTwoFive},
				{Slot: "slot", Op: domain.OpMinNumber, NumVal: &threePointSevenFive},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				if got.Op != domain.OpMinNumber || got.NumVal == nil || *got.NumVal != minusTwoPointTwoFive {
					t.Fatalf("min_number result = %#v, want %v", got, minusTwoPointTwoFive)
				}
			},
		},
		{
			name: "set_union",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpSetUnion, SetItems: []string{"b", "a"}},
				{Slot: "slot", Op: domain.OpSetUnion, SetItems: []string{"c", "b"}},
				{Slot: "slot", Op: domain.OpSetUnion, SetItems: []string{"a", "d"}},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				want := []string{"a", "b", "c", "d"}
				if got.Op != domain.OpSetUnion || !slices.Equal(got.SetVal, want) {
					t.Fatalf("set_union result = %#v, want %v", got, want)
				}
			},
		},
		{
			name: "latest_by_revision",
			obs: [3]domain.SlotObservation{
				{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`{"v":1}`)},
				{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`{"v":2}`)},
				{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 2, ValueJSON: []byte(`{"v":3}`)},
			},
			check: func(t *testing.T, got domain.SlotState) {
				t.Helper()
				if got.Op != domain.OpLatestByRevision || !got.HasRev || got.Rev != 2 || got.Conflict {
					t.Fatalf("latest_by_revision result = %#v, want rev=2 conflict=false", got)
				}
				if string(got.ValueJSON) != `{"v":3}` {
					t.Fatalf("latest_by_revision ValueJSON = %q, want %q", got.ValueJSON, `{"v":3}`)
				}
				if len(got.PayloadDigest) != 64 {
					t.Fatalf("latest_by_revision PayloadDigest length = %d, want 64", len(got.PayloadDigest))
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			first := applySlotSequence(t, []domain.SlotObservation{tc.obs[0]})
			second := applySlotSequence(t, []domain.SlotObservation{tc.obs[1]})
			third := applySlotSequence(t, []domain.SlotObservation{tc.obs[2]})

			idem := applySlotSequence(t, []domain.SlotObservation{tc.obs[0], tc.obs[0]})
			requireDeepEqual(t, idem, first, tc.name+" idempotency")

			ab := applySlotSequence(t, []domain.SlotObservation{tc.obs[0], tc.obs[1]})
			ba := applySlotSequence(t, []domain.SlotObservation{tc.obs[1], tc.obs[0]})
			requireDeepEqual(t, ba, ab, tc.name+" commutativity")

			items := []domain.SlotObservation{tc.obs[0], tc.obs[1], tc.obs[2]}
			perms := permutations(items)
			if len(perms) != 6 {
				t.Fatalf("permutation count = %d, want 6", len(perms))
			}
			var converged domain.SlotState
			for i, perm := range perms {
				got := applySlotSequence(t, perm)
				if i == 0 {
					converged = got
				} else {
					requireDeepEqual(t, got, converged, tc.name+" permutation convergence")
				}
			}
			tc.check(t, converged)
			_ = second
			_ = third
		})
	}

	t.Run("negative zero normalization", func(t *testing.T) {
		t.Parallel()
		for _, op := range []domain.LatticeOp{domain.OpMaxNumber, domain.OpMinNumber} {
			negFirst := applySlotSequence(t, []domain.SlotObservation{
				{Slot: "slot", Op: op, NumVal: &negZero},
				{Slot: "slot", Op: op, NumVal: &zero},
			})
			posFirst := applySlotSequence(t, []domain.SlotObservation{
				{Slot: "slot", Op: op, NumVal: &zero},
				{Slot: "slot", Op: op, NumVal: &negZero},
			})
			requireDeepEqual(t, negFirst, posFirst, string(op)+" -0/+0 commutativity")
			if negFirst.NumVal == nil || math.Signbit(*negFirst.NumVal) {
				t.Fatalf("%s result = %#v, want positive zero", op, negFirst)
			}
		}
	})

	t.Run("set union empty is non-nil", func(t *testing.T) {
		t.Parallel()
		got, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpSetUnion})
		if err != nil {
			t.Fatalf("MergeSlot empty set_union: %v", err)
		}
		if got.SetVal == nil || len(got.SetVal) != 0 {
			t.Fatalf("empty set_union SetVal = %#v, want non-nil empty slice", got.SetVal)
		}
	})

	t.Run("nil observation no-ops", func(t *testing.T) {
		t.Parallel()
		timeNil, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{Slot: "s", Op: domain.OpMinTime})
		if err != nil {
			t.Fatalf("MergeSlot nil min_time: %v", err)
		}
		requireDeepEqual(t, timeNil, domain.SlotState{Op: domain.OpMinTime, SetVal: []string{}}, "nil min_time init")

		numNil, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{Slot: "s", Op: domain.OpMaxNumber})
		if err != nil {
			t.Fatalf("MergeSlot nil max_number: %v", err)
		}
		requireDeepEqual(t, numNil, domain.SlotState{Op: domain.OpMaxNumber, SetVal: []string{}}, "nil max_number init")

		existingNum := 7.5
		curNum := domain.SlotState{Op: domain.OpMinNumber, NumVal: &existingNum, SetVal: []string{"keep"}}
		kept, err := domain.MergeSlot(curNum, true, domain.SlotObservation{Slot: "s", Op: domain.OpMinNumber})
		if err != nil {
			t.Fatalf("MergeSlot nil min_number keep: %v", err)
		}
		requireDeepEqual(t, kept, curNum, "nil min_number keep")
		if kept.NumVal == curNum.NumVal {
			t.Fatal("nil min_number no-op shares NumVal pointer")
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		t.Parallel()
		zeroTime := time.Time{}
		nan := math.NaN()
		posInf := math.Inf(1)
		negInf := math.Inf(-1)
		curMaxTime := domain.SlotState{Op: domain.OpMaxTime, SetVal: []string{}}
		cases := []struct {
			name   string
			cur    domain.SlotState
			hasCur bool
			obs    domain.SlotObservation
		}{
			{"blank slot", domain.SlotState{}, false, domain.SlotObservation{Slot: " \t\n", Op: domain.OpMaxTime}},
			{"unknown op", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.LatticeOp("bogus")}},
			{"op mismatch", curMaxTime, true, domain.SlotObservation{Slot: "slot", Op: domain.OpMinTime}},
			{"zero time", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpMaxTime, TimeVal: &zeroTime}},
			{"NaN", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpMaxNumber, NumVal: &nan}},
			{"positive infinity", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpMinNumber, NumVal: &posInf}},
			{"negative infinity", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpMaxNumber, NumVal: &negInf}},
			{"nil value JSON", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1}},
			{"empty value JSON", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte{}}},
			{"whitespace value JSON", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(" \t")}},
			{"malformed value JSON", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte("{")}},
			{"trailing garbage", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`{"a":1} trailing`)}},
			{"second JSON value", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`{"a":1} {"b":2}`)}},
			{"trailing null", domain.SlotState{}, false, domain.SlotObservation{Slot: "slot", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`{"a":1} null`)}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				if _, err := domain.MergeSlot(tc.cur, tc.hasCur, tc.obs); err == nil {
					t.Fatalf("MergeSlot(%s) returned nil error", tc.name)
				}
			})
		}
	})
}

func TestLatestByRevisionConflictAndPrecision(t *testing.T) {
	t.Parallel()
	revOp := domain.OpLatestByRevision

	t.Run("malformed UTF-8 is rejected while valid UTF-8 is preserved", func(t *testing.T) {
		t.Parallel()
		invalid := []byte{0x22, 0xe9, 0x22}
		got, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot: "carrier_status", Op: revOp, Rev: 7, ValueJSON: invalid,
		})
		if err == nil {
			t.Fatalf("MergeSlot accepted malformed UTF-8 as %q", got.ValueJSON)
		}
		requireDeepEqual(t, got, domain.SlotState{}, "zero slot on malformed UTF-8")

		valid := []byte("\"\u00e9\"")
		accepted, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot: "carrier_status", Op: revOp, Rev: 7, ValueJSON: valid,
		})
		if err != nil {
			t.Fatalf("MergeSlot rejected valid UTF-8: %v", err)
		}
		if !accepted.HasRev || accepted.Rev != 7 || accepted.Conflict {
			t.Fatalf("accepted slot = %#v, want rev=7 conflict=false", accepted)
		}
		if string(accepted.ValueJSON) != `"é"` {
			t.Fatalf("accepted ValueJSON = %q, want %q", accepted.ValueJSON, `"é"`)
		}
		if accepted.PayloadDigest == "" {
			t.Fatal("accepted PayloadDigest is empty")
		}
	})

	t.Run("equivalent JSON formatting does not conflict", func(t *testing.T) {
		t.Parallel()
		a := domain.SlotObservation{Slot: "s", Op: revOp, Rev: 1, ValueJSON: []byte(`{"a":1,"b":2}`)}
		b := domain.SlotObservation{Slot: "s", Op: revOp, Rev: 1, ValueJSON: []byte(`{"b": 2, "a": 1}`)}
		ab := applySlotSequence(t, []domain.SlotObservation{a, b})
		ba := applySlotSequence(t, []domain.SlotObservation{b, a})
		requireDeepEqual(t, ab, ba, "equivalent JSON commutativity")
		if ab.Conflict {
			t.Fatalf("equivalent JSON formatting produced conflict: %#v", ab)
		}
		if string(ab.ValueJSON) != `{"a":1,"b":2}` {
			t.Fatalf("canonical ValueJSON = %q, want %q", ab.ValueJSON, `{"a":1,"b":2}`)
		}
		if ab.PayloadDigest == "" {
			t.Fatal("PayloadDigest is empty")
		}
	})

	t.Run("greater than 53-bit integers remain exact", func(t *testing.T) {
		t.Parallel()
		first := domain.SlotObservation{Slot: "s", Op: revOp, Rev: 1, ValueJSON: []byte(`{"id":9007199254740992}`)}
		second := domain.SlotObservation{Slot: "s", Op: revOp, Rev: 1, ValueJSON: []byte(`{"id":9007199254740993}`)}
		single := applySlotSequence(t, []domain.SlotObservation{second})
		if string(single.ValueJSON) != `{"id":9007199254740993}` {
			t.Fatalf("exact integer ValueJSON = %q, want %q", single.ValueJSON, `{"id":9007199254740993}`)
		}
		ab := applySlotSequence(t, []domain.SlotObservation{first, second})
		ba := applySlotSequence(t, []domain.SlotObservation{second, first})
		requireDeepEqual(t, ab, ba, ">53-bit conflict commutativity")
		if !ab.Conflict {
			t.Fatalf(">53-bit differing integers did not conflict: %#v", ab)
		}
		if ab.ValueJSON != nil || ab.PayloadDigest != "" {
			t.Fatalf("conflict state retained payload: %#v", ab)
		}
	})

	t.Run("same revision different payloads converge to conflict", func(t *testing.T) {
		t.Parallel()
		approved := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"APPROVED"`)}
		changes := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"CHANGES_REQUESTED"`)}
		first := applySlotSequence(t, []domain.SlotObservation{approved, changes})
		second := applySlotSequence(t, []domain.SlotObservation{changes, approved})
		requireDeepEqual(t, first, second, "same-rev conflict commutativity")
		if !first.Conflict || first.ValueJSON != nil || first.PayloadDigest != "" {
			t.Fatalf("conflict SlotState = %#v, want conflict=true value_json=nil digest=''", first)
		}
		if first.Rev != 1 || !first.HasRev {
			t.Fatalf("conflict revision = %#v, want rev=1 has_rev=true", first)
		}

		eval := func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{
				Pins:   map[string]domain.TriBool{"ready": domain.TriTrue, "approved": domain.TriTrue},
				GCWhen: domain.TriTrue,
			}
		}
		now := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)
		cur := domain.GateState{Pins: map[string]domain.TriBool{"ready": domain.TriFalse}}
		state, result, err := domain.ApplyObservations(cur, []domain.SlotObservation{approved, changes}, eval, now)
		if err != nil {
			t.Fatalf("ApplyObservations conflict: %v", err)
		}
		if !state.Conflict || !result.Conflict {
			t.Fatalf("conflict not propagated: state=%#v result=%#v", state, result)
		}
		requireDeepEqual(t, state.Pins, map[string]domain.TriBool{
			"ready":    domain.TriUnknown,
			"approved": domain.TriUnknown,
		}, "conflicted pins downgraded to explicit unknown")
		if len(result.Rising) != 0 {
			t.Fatalf("Rising = %v, want empty under conflict", result.Rising)
		}
		if len(result.Falling) != 0 {
			t.Fatalf("Falling = %v, want empty under conflict", result.Falling)
		}
		if !slices.Equal(result.Changed, []string{"ready"}) {
			t.Fatalf("Changed = %v, want [ready]", result.Changed)
		}
		if state.ResolvedAt != nil {
			t.Fatalf("ResolvedAt = %v, want nil under conflict", state.ResolvedAt)
		}
	})

	t.Run("all six permutations of revision conflict and upgrade converge", func(t *testing.T) {
		t.Parallel()
		a := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"A"`)}
		b := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"B"`)}
		c := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 2, ValueJSON: []byte(`"C"`)}
		perms := permutations([]domain.SlotObservation{a, b, c})
		if len(perms) != 6 {
			t.Fatalf("permutation count = %d, want 6", len(perms))
		}
		want := applySlotSequence(t, []domain.SlotObservation{c})
		for _, perm := range perms {
			got := applySlotSequence(t, perm)
			requireDeepEqual(t, got, want, "revision permutation convergence")
			if got.Rev != 2 || got.Conflict || !got.HasRev {
				t.Fatalf("converged state = %#v, want rev=2 conflict=false", got)
			}
			if string(got.ValueJSON) != `"C"` {
				t.Fatalf("converged ValueJSON = %q, want %q", got.ValueJSON, `"C"`)
			}
		}
	})

	t.Run("all six permutations of revision conflict and upgrade converge through gate", func(t *testing.T) {
		t.Parallel()
		a := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"A"`)}
		b := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 1, ValueJSON: []byte(`"B"`)}
		c := domain.SlotObservation{Slot: "review", Op: revOp, Rev: 2, ValueJSON: []byte(`"C"`)}
		perms := permutations([]domain.SlotObservation{a, b, c})
		if len(perms) != 6 {
			t.Fatalf("permutation count = %d, want 6", len(perms))
		}
		eval := func(slots map[string]domain.SlotState) domain.DerivedResult {
			ready := domain.TriFalse
			if slot, ok := slots["review"]; ok && !slot.Conflict && string(slot.ValueJSON) == `"C"` {
				ready = domain.TriTrue
			}
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": ready}}
		}
		now := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)
		for _, perm := range perms {
			state := domain.GateState{}
			var result domain.ApplyResult
			var err error
			for _, obs := range perm {
				state, result, err = domain.ApplyObservations(state, []domain.SlotObservation{obs}, eval, now)
				if err != nil {
					t.Fatalf("ApplyObservations(%#v): %v", obs, err)
				}
			}
			if state.Conflict || result.Conflict {
				t.Fatalf("final conflict = state:%t result:%t, want both false", state.Conflict, result.Conflict)
			}
			requireDeepEqual(t, state.Pins, map[string]domain.TriBool{"ready": domain.TriTrue}, "revision permutation pins convergence")
			slot, ok := state.Slots["review"]
			if !ok {
				t.Fatalf("review slot missing after permutation")
			}
			if !slot.HasRev || slot.Rev != 2 || slot.Conflict || string(slot.ValueJSON) != `"C"` {
				t.Fatalf("review slot = %#v, want rev=2 value=C conflict=false", slot)
			}
		}
	})
}

func TestSupplierOrder24Permutations(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)
	delayTime := t0
	reshipTime := t0.Add(24 * time.Hour)
	waybillTime := t0.Add(36 * time.Hour)
	receiptTime := t0.Add(72 * time.Hour)
	earlyReceiptTime := t0.Add(12 * time.Hour)
	logicalNow := t0.Add(96 * time.Hour)
	exceptionJSON := []byte(`"exception"`)

	type event struct {
		name string
		obs  []domain.SlotObservation
	}
	wantEvidence := []string{"carrier:waybill", "erp:grn", "mail:delay", "mail:reship"}
	events := []event{
		{name: "delay_mail", obs: []domain.SlotObservation{
			{Slot: "delay_at", Op: domain.OpMaxTime, TimeVal: &delayTime},
			{Slot: "evidence_refs", Op: domain.OpSetUnion, SetItems: []string{"mail:delay"}},
		}},
		{name: "reship_mail", obs: []domain.SlotObservation{
			{Slot: "reship_at", Op: domain.OpMaxTime, TimeVal: &reshipTime},
			{Slot: "evidence_refs", Op: domain.OpSetUnion, SetItems: []string{"mail:reship"}},
		}},
		{name: "carrier_track", obs: []domain.SlotObservation{
			{Slot: "waybill_at", Op: domain.OpMaxTime, TimeVal: &waybillTime},
			{Slot: "carrier_status", Op: domain.OpLatestByRevision, Rev: 7, ValueJSON: exceptionJSON},
			{Slot: "evidence_refs", Op: domain.OpSetUnion, SetItems: []string{"carrier:waybill"}},
		}},
		{name: "warehouse_grn", obs: []domain.SlotObservation{
			{Slot: "receipt_at", Op: domain.OpMaxTime, TimeVal: &receiptTime},
			{Slot: "evidence_refs", Op: domain.OpSetUnion, SetItems: []string{"erp:grn"}},
		}},
	}
	perms := permutations(events)
	if len(perms) != 24 {
		t.Fatalf("permutation count = %d, want 24", len(perms))
	}
	var baseline domain.GateState
	for i, perm := range perms {
		state := domain.GateState{}
		for _, ev := range perm {
			var err error
			state, _, err = domain.ApplyObservations(state, ev.obs, supplierOrderEval, logicalNow)
			if err != nil {
				t.Fatalf("permutation %d event %s: %v", i, ev.name, err)
			}
		}
		for _, ev := range perm {
			var (
				result domain.ApplyResult
				err    error
			)
			state, result, err = domain.ApplyObservations(state, ev.obs, supplierOrderEval, logicalNow)
			if err != nil {
				t.Fatalf("permutation %d duplicate %s: %v", i, ev.name, err)
			}
			if len(result.Rising) != 0 || len(result.Falling) != 0 || len(result.Changed) != 0 || result.Conflict {
				t.Fatalf("permutation %d duplicate %s produced edges: %#v", i, ev.name, result)
			}
		}
		evidence, ok := state.Slots["evidence_refs"]
		if !ok {
			t.Fatalf("permutation %d missing evidence_refs slot", i)
		}
		if evidence.Op != domain.OpSetUnion {
			t.Fatalf("permutation %d evidence_refs op = %q, want %q", i, evidence.Op, domain.OpSetUnion)
		}
		if !slices.Equal(evidence.SetVal, wantEvidence) {
			t.Fatalf("permutation %d evidence_refs = %v, want %v", i, evidence.SetVal, wantEvidence)
		}
		if i == 0 {
			baseline = state
			continue
		}
		requireDeepEqual(t, state.Slots, baseline.Slots, "supplier_order slots convergence")
		requireDeepEqual(t, state.Pins, baseline.Pins, "supplier_order pins convergence")
		if state.Conflict != baseline.Conflict {
			t.Fatalf("permutation %d Conflict = %t, want %t", i, state.Conflict, baseline.Conflict)
		}
	}
	if baseline.Conflict {
		t.Fatalf("baseline unexpectedly conflicted: %#v", baseline)
	}
	if baseline.Pins["awaiting_waybill"] != domain.TriFalse {
		t.Fatalf("awaiting_waybill = %v, want TriFalse", baseline.Pins["awaiting_waybill"])
	}
	if baseline.Pins["transit_blocked"] != domain.TriFalse {
		t.Fatalf("transit_blocked = %v, want TriFalse", baseline.Pins["transit_blocked"])
	}
	if baseline.Pins["resolved"] != domain.TriTrue {
		t.Fatalf("resolved = %v, want TriTrue", baseline.Pins["resolved"])
	}
	if baseline.ResolvedAt == nil || !baseline.ResolvedAt.Equal(logicalNow) {
		t.Fatalf("ResolvedAt = %v, want %v", baseline.ResolvedAt, logicalNow)
	}

	t.Run("early warehouse receipt keeps incident open", func(t *testing.T) {
		t.Parallel()
		earlyEvents := []event{
			{name: "delay_mail", obs: []domain.SlotObservation{{Slot: "delay_at", Op: domain.OpMaxTime, TimeVal: &delayTime}}},
			{name: "reship_mail", obs: []domain.SlotObservation{{Slot: "reship_at", Op: domain.OpMaxTime, TimeVal: &reshipTime}}},
			{name: "carrier_track", obs: []domain.SlotObservation{
				{Slot: "waybill_at", Op: domain.OpMaxTime, TimeVal: &waybillTime},
				{Slot: "carrier_status", Op: domain.OpLatestByRevision, Rev: 7, ValueJSON: exceptionJSON},
			}},
			{name: "warehouse_grn", obs: []domain.SlotObservation{{Slot: "receipt_at", Op: domain.OpMaxTime, TimeVal: &earlyReceiptTime}}},
		}
		earlyPerms := permutations(earlyEvents)
		if len(earlyPerms) != 24 {
			t.Fatalf("permutation count = %d, want 24", len(earlyPerms))
		}
		var want domain.GateState
		for i, perm := range earlyPerms {
			state := domain.GateState{}
			for _, ev := range perm {
				var err error
				state, _, err = domain.ApplyObservations(state, ev.obs, supplierOrderEval, logicalNow)
				if err != nil {
					t.Fatalf("early receipt permutation %d event %s: %v", i, ev.name, err)
				}
			}
			if i == 0 {
				want = state
				continue
			}
			requireDeepEqual(t, state, want, "early receipt permutation convergence")
		}
		if want.Pins["awaiting_waybill"] != domain.TriFalse {
			t.Fatalf("awaiting_waybill = %v, want TriFalse", want.Pins["awaiting_waybill"])
		}
		if want.Pins["transit_blocked"] != domain.TriTrue {
			t.Fatalf("transit_blocked = %v, want TriTrue", want.Pins["transit_blocked"])
		}
		if want.Pins["resolved"] != domain.TriFalse {
			t.Fatalf("resolved = %v, want TriFalse", want.Pins["resolved"])
		}
		if want.ResolvedAt != nil {
			t.Fatalf("ResolvedAt = %v, want nil", want.ResolvedAt)
		}
	})

	t.Run("missing waybill raises awaiting_waybill", func(t *testing.T) {
		t.Parallel()
		missingWaybillEvents := []event{
			{name: "delay_mail", obs: []domain.SlotObservation{{Slot: "delay_at", Op: domain.OpMaxTime, TimeVal: &delayTime}}},
			{name: "reship_mail", obs: []domain.SlotObservation{{Slot: "reship_at", Op: domain.OpMaxTime, TimeVal: &reshipTime}}},
			{name: "carrier_track", obs: []domain.SlotObservation{
				{Slot: "carrier_status", Op: domain.OpLatestByRevision, Rev: 7, ValueJSON: exceptionJSON},
			}},
		}
		missingPerms := permutations(missingWaybillEvents)
		if len(missingPerms) != 6 {
			t.Fatalf("permutation count = %d, want 6", len(missingPerms))
		}
		var want domain.GateState
		for i, perm := range missingPerms {
			state := domain.GateState{}
			for _, ev := range perm {
				var err error
				state, _, err = domain.ApplyObservations(state, ev.obs, supplierOrderEval, logicalNow)
				if err != nil {
					t.Fatalf("missing waybill permutation %d event %s: %v", i, ev.name, err)
				}
			}
			if i == 0 {
				want = state
				continue
			}
			requireDeepEqual(t, state, want, "missing waybill permutation convergence")
		}
		if want.Pins["awaiting_waybill"] != domain.TriTrue {
			t.Fatalf("awaiting_waybill = %v, want TriTrue", want.Pins["awaiting_waybill"])
		}
		if want.Pins["transit_blocked"] != domain.TriTrue {
			t.Fatalf("transit_blocked = %v, want TriTrue", want.Pins["transit_blocked"])
		}
		if want.Pins["resolved"] != domain.TriFalse {
			t.Fatalf("resolved = %v, want TriFalse", want.Pins["resolved"])
		}
	})
}

func TestGateObservationsEdgesAndGC(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)

	t.Run("gc exemption and retention", func(t *testing.T) {
		t.Parallel()
		start := domain.GateState{}
		unresolved := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte("false")}
		state, _, err := domain.ApplyObservations(start, []domain.SlotObservation{unresolved}, doneEval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations unresolved: %v", err)
		}
		if state.ResolvedAt != nil {
			t.Fatalf("ResolvedAt = %v, want nil before resolution", state.ResolvedAt)
		}
		if domain.CanGC(state, t0.Add(45*24*time.Hour), 30*24*time.Hour) {
			t.Fatal("unresolved state was eligible for GC after 45d")
		}

		tResolved := t0.Add(45 * 24 * time.Hour)
		resolvedObs := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 2, ValueJSON: []byte("true")}
		state, result, err := domain.ApplyObservations(state, []domain.SlotObservation{resolvedObs}, doneEval, tResolved)
		if err != nil {
			t.Fatalf("ApplyObservations resolved: %v", err)
		}
		if state.ResolvedAt == nil || !state.ResolvedAt.Equal(tResolved.UTC()) {
			t.Fatalf("ResolvedAt = %v, want %v", state.ResolvedAt, tResolved.UTC())
		}
		if !slices.Equal(result.Rising, []string{"done"}) || !slices.Equal(result.Changed, []string{"done"}) {
			t.Fatalf("resolution edges = %#v, want rising/changed [done]", result)
		}
		if domain.CanGC(state, tResolved.Add(29*24*time.Hour+23*time.Hour), 30*24*time.Hour) {
			t.Fatal("resolved state eligible for GC before 30d")
		}
		if !domain.CanGC(state, tResolved.Add(30*24*time.Hour), 30*24*time.Hour) {
			t.Fatal("resolved state not eligible for GC at 30d")
		}
		if domain.CanGC(state, time.Time{}, 30*24*time.Hour) {
			t.Fatal("CanGC returned true for zero logicalNow")
		}
		if domain.CanGC(state, tResolved.Add(30*24*time.Hour), 0) {
			t.Fatal("CanGC returned true for zero idleFor")
		}
		if domain.CanGC(state, tResolved.Add(30*24*time.Hour), -time.Hour) {
			t.Fatal("CanGC returned true for negative idleFor")
		}
		conflictTime := *state.ResolvedAt
		if domain.CanGC(domain.GateState{Conflict: true, ResolvedAt: &conflictTime}, tResolved.Add(30*24*time.Hour), 30*24*time.Hour) {
			t.Fatal("CanGC returned true for conflicting state")
		}

		state, _, err = domain.ApplyObservations(state, []domain.SlotObservation{resolvedObs}, doneEval, tResolved.Add(10*24*time.Hour))
		if err != nil {
			t.Fatalf("ApplyObservations repeated resolution: %v", err)
		}
		if state.ResolvedAt == nil || !state.ResolvedAt.Equal(tResolved.UTC()) {
			t.Fatalf("ResolvedAt after repeated resolution = %v, want earliest %v", state.ResolvedAt, tResolved.UTC())
		}

		reopenedObs := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 3, ValueJSON: []byte("false")}
		state, result, err = domain.ApplyObservations(state, []domain.SlotObservation{reopenedObs}, doneEval, tResolved.Add(11*24*time.Hour))
		if err != nil {
			t.Fatalf("ApplyObservations reopened: %v", err)
		}
		if state.ResolvedAt != nil {
			t.Fatalf("ResolvedAt = %v, want nil after reopening", state.ResolvedAt)
		}
		if !slices.Equal(result.Falling, []string{"done"}) || !slices.Equal(result.Changed, []string{"done"}) {
			t.Fatalf("reopen edges = %#v, want falling/changed [done]", result)
		}
		if domain.CanGC(state, tResolved.Add(100*24*time.Hour), 30*24*time.Hour) {
			t.Fatal("reopened state eligible for GC")
		}

		tReResolved := tResolved.Add(12 * 24 * time.Hour)
		reResolvedObs := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 4, ValueJSON: []byte("true")}
		state, _, err = domain.ApplyObservations(state, []domain.SlotObservation{reResolvedObs}, doneEval, tReResolved)
		if err != nil {
			t.Fatalf("ApplyObservations re-resolved: %v", err)
		}
		if state.ResolvedAt == nil || !state.ResolvedAt.Equal(tReResolved.UTC()) {
			t.Fatalf("ResolvedAt after re-resolution = %v, want %v", state.ResolvedAt, tReResolved.UTC())
		}

		conflictObs := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 4, ValueJSON: []byte("false")}
		state, result, err = domain.ApplyObservations(state, []domain.SlotObservation{conflictObs}, doneEval, tReResolved.Add(time.Hour))
		if err != nil {
			t.Fatalf("ApplyObservations conflict after resolution: %v", err)
		}
		if !state.Conflict || state.ResolvedAt != nil {
			t.Fatalf("conflict state = %#v, want conflict=true ResolvedAt=nil", state)
		}
		requireDeepEqual(t, state.Pins, map[string]domain.TriBool{"done": domain.TriUnknown}, "conflict pins downgraded to explicit unknown")
		if !result.Conflict {
			t.Fatalf("conflict result = %#v, want Conflict=true", result)
		}
		if !slices.Equal(result.Falling, []string{"done"}) {
			t.Fatalf("conflict Falling = %v, want [done]", result.Falling)
		}
		if domain.CanGC(state, tReResolved.Add(100*24*time.Hour), 30*24*time.Hour) {
			t.Fatal("conflicting state eligible for GC")
		}

		upgradeObs := domain.SlotObservation{Slot: "done", Op: domain.OpLatestByRevision, Rev: 5, ValueJSON: []byte("true")}
		tUpgraded := tReResolved.Add(2 * time.Hour)
		state, result, err = domain.ApplyObservations(state, []domain.SlotObservation{upgradeObs}, doneEval, tUpgraded)
		if err != nil {
			t.Fatalf("ApplyObservations conflict upgrade: %v", err)
		}
		if state.Conflict || state.ResolvedAt == nil || !state.ResolvedAt.Equal(tUpgraded.UTC()) {
			t.Fatalf("upgraded state = %#v, want conflict=false ResolvedAt=%v", state, tUpgraded.UTC())
		}
		if !slices.Equal(result.Rising, []string{"done"}) || result.Conflict {
			t.Fatalf("upgrade result = %#v, want rising [done] conflict=false", result)
		}
	})

	t.Run("pin disappearance emits falling and changed", func(t *testing.T) {
		t.Parallel()
		cur := domain.GateState{Pins: map[string]domain.TriBool{
			"ready": domain.TriTrue,
			"z":     domain.TriTrue,
			"a":     domain.TriFalse,
		}}
		eval := func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{Pins: map[string]domain.TriBool{
				"a": domain.TriTrue,
				"m": domain.TriTrue,
			}}
		}
		next, result, err := domain.ApplyObservations(cur, nil, eval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations pin disappearance: %v", err)
		}
		if !slices.Equal(result.Rising, []string{"a", "m"}) {
			t.Fatalf("Rising = %v, want [a m]", result.Rising)
		}
		if !slices.Equal(result.Falling, []string{"ready", "z"}) {
			t.Fatalf("Falling = %v, want [ready z]", result.Falling)
		}
		if !slices.Equal(result.Changed, []string{"a", "m", "ready", "z"}) {
			t.Fatalf("Changed = %v, want [a m ready z]", result.Changed)
		}
		requireDeepEqual(t, next.Pins, map[string]domain.TriBool{"a": domain.TriTrue, "m": domain.TriTrue}, "next pins")

		readyOnly := domain.GateState{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}}
		next, result, err = domain.ApplyObservations(readyOnly, nil, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations empty derived: %v", err)
		}
		if next.Pins == nil || len(next.Pins) != 0 {
			t.Fatalf("next.Pins = %#v, want non-nil empty map", next.Pins)
		}
		if result.Rising == nil || result.Falling == nil || result.Changed == nil {
			t.Fatalf("ApplyResult contains nil slices: %#v", result)
		}
		if !slices.Equal(result.Falling, []string{"ready"}) || !slices.Equal(result.Changed, []string{"ready"}) {
			t.Fatalf("falling edges = %#v, want falling/changed [ready]", result)
		}
	})

	t.Run("batch rollback and input isolation", func(t *testing.T) {
		t.Parallel()
		cur := domain.GateState{
			Slots: map[string]domain.SlotState{
				"keep": {Op: domain.OpMaxTime, TimeVal: &t0, SetVal: []string{}},
			},
			Pins:       map[string]domain.TriBool{"ready": domain.TriTrue},
			Conflict:   false,
			ResolvedAt: &t0,
		}
		before := cur.Clone()
		eval := func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}, GCWhen: domain.TriTrue}
		}
		valid := domain.SlotObservation{Slot: "new", Op: domain.OpSetUnion, SetItems: []string{"x"}}
		invalidCases := []struct {
			name string
			obs  domain.SlotObservation
		}{
			{"blank slot", domain.SlotObservation{Slot: " \t", Op: domain.OpMaxTime, TimeVal: &t0}},
			{"unknown op", domain.SlotObservation{Slot: "bad", Op: domain.LatticeOp("bogus")}},
			{"malformed JSON", domain.SlotObservation{Slot: "rev", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte("{")}},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got, result, err := domain.ApplyObservations(cur, []domain.SlotObservation{valid, tc.obs}, eval, t0)
				if err == nil {
					t.Fatalf("ApplyObservations(%s) returned nil error", tc.name)
				}
				requireDeepEqual(t, got, domain.GateState{}, "zero state on error")
				requireDeepEqual(t, result, domain.ApplyResult{}, "zero result on error")
				requireDeepEqual(t, cur, before, "cur unchanged on error")
			})
		}

		if _, _, err := domain.ApplyObservations(cur, []domain.SlotObservation{valid}, nil, t0); err == nil {
			t.Fatal("nil evaluator returned nil error")
		}
		if _, _, err := domain.ApplyObservations(cur, []domain.SlotObservation{valid}, eval, time.Time{}); err == nil {
			t.Fatal("zero logicalNow returned nil error")
		}
		requireDeepEqual(t, cur, before, "cur unchanged after argument validation errors")
	})

	t.Run("deep clone and evaluator mutation isolation", func(t *testing.T) {
		t.Parallel()
		cur := domain.GateState{
			Slots: map[string]domain.SlotState{
				"t":   {Op: domain.OpMaxTime, TimeVal: &t0, SetVal: []string{}},
				"set": {Op: domain.OpSetUnion, SetVal: []string{"a", "b"}},
				"rev": {Op: domain.OpLatestByRevision, HasRev: true, Rev: 1, ValueJSON: []byte(`{"x":1}`), PayloadDigest: "abc", SetVal: []string{}},
			},
			Pins:       map[string]domain.TriBool{"ready": domain.TriTrue},
			ResolvedAt: &t0,
		}
		before := cur.Clone()
		clone := cur.Clone()
		requireDeepEqual(t, clone, cur, "clone equality")
		mutatedTime := t0.Add(48 * time.Hour)
		clone.Slots["t"] = domain.SlotState{Op: domain.OpMaxTime, TimeVal: &mutatedTime, SetVal: []string{}}
		clone.Slots["set"].SetVal[0] = "mutated"
		clone.Slots["rev"].ValueJSON[0] = 'X'
		clone.Pins["ready"] = domain.TriFalse
		*clone.ResolvedAt = mutatedTime
		requireDeepEqual(t, cur, before, "clone mutation leaked into original")

		mutatingEval := func(slots map[string]domain.SlotState) domain.DerivedResult {
			tSlot := slots["t"]
			*tSlot.TimeVal = t0.Add(999 * time.Hour)
			slots["t"] = tSlot
			setSlot := slots["set"]
			setSlot.SetVal[0] = "mutated-by-eval"
			slots["set"] = setSlot
			revSlot := slots["rev"]
			revSlot.ValueJSON[0] = 'X'
			slots["rev"] = revSlot
			delete(slots, "t")
			slots["injected"] = domain.SlotState{Op: domain.OpSetUnion, SetVal: []string{"bad"}}
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}, GCWhen: domain.TriFalse}
		}
		next, _, err := domain.ApplyObservations(cur, nil, mutatingEval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations mutating eval: %v", err)
		}
		requireDeepEqual(t, cur, before, "cur mutated by ApplyObservations")
		requireDeepEqual(t, next.Slots, before.Slots, "eval mutation leaked into next.Slots")
		if _, exists := next.Slots["injected"]; exists {
			t.Fatal("eval injected slot leaked into next.Slots")
		}
		if next.ResolvedAt != nil {
			t.Fatalf("ResolvedAt = %v, want nil for GCWhen=TriFalse", next.ResolvedAt)
		}
	})

	t.Run("merge no-op and observation isolation", func(t *testing.T) {
		t.Parallel()
		curTime := t0
		curNum := 2.5
		cur := domain.SlotState{
			Op:            domain.OpMaxTime,
			TimeVal:       &curTime,
			NumVal:        &curNum,
			SetVal:        []string{"a"},
			HasRev:        true,
			Rev:           3,
			ValueJSON:     []byte(`{"x":1}`),
			PayloadDigest: "digest",
		}
		noOp, err := domain.MergeSlot(cur, true, domain.SlotObservation{Slot: "s", Op: domain.OpMaxTime})
		if err != nil {
			t.Fatalf("MergeSlot nil time no-op: %v", err)
		}
		requireDeepEqual(t, noOp, cur, "no-op clone equality")
		if noOp.TimeVal == cur.TimeVal || noOp.NumVal == cur.NumVal {
			t.Fatal("no-op result shares pointers with cur")
		}
		*noOp.TimeVal = t0.Add(time.Hour)
		*noOp.NumVal = 9.5
		noOp.SetVal[0] = "changed"
		noOp.ValueJSON[0] = 'X'
		requireDeepEqual(t, cur, domain.SlotState{
			Op:            domain.OpMaxTime,
			TimeVal:       &curTime,
			NumVal:        &curNum,
			SetVal:        []string{"a"},
			HasRev:        true,
			Rev:           3,
			ValueJSON:     []byte(`{"x":1}`),
			PayloadDigest: "digest",
		}, "cur unchanged after mutating no-op result")

		obsTime := t0.Add(2 * time.Hour)
		got, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot:    "s",
			Op:      domain.OpMaxTime,
			TimeVal: &obsTime,
		})
		if err != nil {
			t.Fatalf("MergeSlot time: %v", err)
		}
		obsTime = obsTime.Add(time.Hour)
		if got.TimeVal == nil || !got.TimeVal.Equal(t0.Add(2*time.Hour)) {
			t.Fatalf("TimeVal = %v, want %v", got.TimeVal, t0.Add(2*time.Hour))
		}
		if got.NumVal != nil || got.ValueJSON != nil {
			t.Fatalf("max_time retained unrelated fields: %#v", got)
		}
		if got.SetVal == nil || len(got.SetVal) != 0 {
			t.Fatalf("SetVal = %#v, want non-nil empty slice", got.SetVal)
		}

		obsNum := 4.5
		numGot, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot:   "n",
			Op:     domain.OpMaxNumber,
			NumVal: &obsNum,
		})
		if err != nil {
			t.Fatalf("MergeSlot number: %v", err)
		}
		obsNum = 100
		if numGot.NumVal == nil || *numGot.NumVal != 4.5 {
			t.Fatalf("NumVal = %v, want 4.5", numGot.NumVal)
		}

		obsItems := []string{"b", "a", "b"}
		setGot, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot:     "set",
			Op:       domain.OpSetUnion,
			SetItems: obsItems,
		})
		if err != nil {
			t.Fatalf("MergeSlot set union: %v", err)
		}
		obsItems[0] = "mutated"
		if !slices.Equal(setGot.SetVal, []string{"a", "b"}) {
			t.Fatalf("SetVal = %#v, want [a b]", setGot.SetVal)
		}

		obsJSON := []byte(`{"b": 2, "a": 1}`)
		revGot, err := domain.MergeSlot(domain.SlotState{}, false, domain.SlotObservation{
			Slot:      "rev",
			Op:        domain.OpLatestByRevision,
			Rev:       1,
			ValueJSON: obsJSON,
		})
		if err != nil {
			t.Fatalf("MergeSlot revision: %v", err)
		}
		obsJSON[0] = 'X'
		if string(revGot.ValueJSON) != `{"a":1,"b":2}` {
			t.Fatalf("ValueJSON = %q, want canonical JSON", revGot.ValueJSON)
		}
	})
}

func TestGateDomain_Adversarial(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)

	t.Run("Probe1_SiblingMethodInterference", func(t *testing.T) {
		t.Parallel()
		values := []domain.TriBool{domain.TriUnknown, domain.TriFalse, domain.TriTrue}
		for _, a := range values {
			for _, b := range values {
				beforeA, beforeB := a, b
				_ = domain.Not(domain.And(a, b))
				_ = domain.Or(domain.Not(a), b)
				if a != beforeA || b != beforeB {
					t.Fatalf("Kleene calls mutated inputs: a=%v b=%v", a, b)
				}
			}
		}

		t1 := t0.Add(time.Hour)
		state, _, err := domain.ApplyObservations(domain.GateState{}, []domain.SlotObservation{
			{Slot: "time_slot", Op: domain.OpMaxTime, TimeVal: &t0},
			{Slot: "set_slot", Op: domain.OpSetUnion, SetItems: []string{"b", "a"}},
		}, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations two slots: %v", err)
		}
		state, _, err = domain.ApplyObservations(state, []domain.SlotObservation{
			{Slot: "time_slot", Op: domain.OpMaxTime, TimeVal: &t1},
			{Slot: "set_slot", Op: domain.OpSetUnion, SetItems: []string{"c", "b"}},
		}, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations second batch: %v", err)
		}
		if state.Slots["time_slot"].TimeVal == nil || !state.Slots["time_slot"].TimeVal.Equal(t1) {
			t.Fatalf("time_slot = %#v, want %v", state.Slots["time_slot"], t1)
		}
		if !slices.Equal(state.Slots["set_slot"].SetVal, []string{"a", "b", "c"}) {
			t.Fatalf("set_slot = %#v, want [a b c]", state.Slots["set_slot"])
		}
		if state.Slots["time_slot"].SetVal == nil || state.Slots["set_slot"].TimeVal != nil {
			t.Fatalf("slot fields cross-contaminated: %#v", state.Slots)
		}
	})

	t.Run("Probe2_KeyQuotaCollisions", func(t *testing.T) {
		t.Parallel()
		revOp := domain.OpLatestByRevision
		state, result, err := domain.ApplyObservations(domain.GateState{}, []domain.SlotObservation{
			{Slot: "a", Op: revOp, Rev: 1, ValueJSON: []byte(`"A1"`)},
			{Slot: "b", Op: revOp, Rev: 1, ValueJSON: []byte(`"B1"`)},
			{Slot: "a", Op: revOp, Rev: 1, ValueJSON: []byte(`"A2"`)},
		}, func(slots map[string]domain.SlotState) domain.DerivedResult {
			pins := map[string]domain.TriBool{}
			for key, slot := range slots {
				if slot.Conflict {
					pins[key] = domain.TriTrue
				}
			}
			return domain.DerivedResult{Pins: pins, GCWhen: domain.TriFalse}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations colliding keys: %v", err)
		}
		if !state.Conflict || !result.Conflict {
			t.Fatalf("expected conflict from slot a: state=%#v result=%#v", state, result)
		}
		if !state.Slots["a"].Conflict {
			t.Fatalf("slot a = %#v, want conflict", state.Slots["a"])
		}
		if state.Slots["b"].Conflict || string(state.Slots["b"].ValueJSON) != `"B1"` || state.Slots["b"].Rev != 1 {
			t.Fatalf("slot b corrupted by slot a conflict: %#v", state.Slots["b"])
		}
		requireDeepEqual(t, state.Pins, map[string]domain.TriBool{"a": domain.TriUnknown}, "conflict pins downgraded to explicit unknown")

		setState, _, err := domain.ApplyObservations(domain.GateState{}, []domain.SlotObservation{
			{Slot: "s", Op: domain.OpSetUnion, SetItems: []string{"b", "a", "b", "a"}},
		}, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations set union: %v", err)
		}
		if !slices.Equal(setState.Slots["s"].SetVal, []string{"a", "b"}) {
			t.Fatalf("set union = %#v, want [a b]", setState.Slots["s"].SetVal)
		}
	})

	t.Run("Probe3_WeakOracles", func(t *testing.T) {
		t.Parallel()
		obs := domain.SlotObservation{
			Slot:      "s",
			Op:        domain.OpLatestByRevision,
			Rev:       9007199254740993,
			ValueJSON: []byte(`{"id":9007199254740993}`),
		}
		got, err := domain.MergeSlot(domain.SlotState{}, false, obs)
		if err != nil {
			t.Fatalf("MergeSlot precision: %v", err)
		}
		if string(got.ValueJSON) != `{"id":9007199254740993}` {
			t.Fatalf("ValueJSON = %q, want exact >53-bit integer", got.ValueJSON)
		}
		if len(got.PayloadDigest) != 64 {
			t.Fatalf("PayloadDigest length = %d, want 64", len(got.PayloadDigest))
		}
		for _, char := range got.PayloadDigest {
			if !isLowerHexRune(char) {
				t.Fatalf("PayloadDigest %q contains non-lowercase-hex character %q", got.PayloadDigest, char)
			}
		}

		cur := domain.GateState{Pins: map[string]domain.TriBool{"ready": domain.TriFalse}}
		next, result, err := domain.ApplyObservations(cur, nil, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations rising: %v", err)
		}
		if next.Pins["ready"] != domain.TriTrue {
			t.Fatalf("next.Pins[ready] = %v, want TriTrue", next.Pins["ready"])
		}
		if !slices.Equal(result.Rising, []string{"ready"}) || !slices.Equal(result.Changed, []string{"ready"}) {
			t.Fatalf("rising result = %#v, want rising/changed [ready]", result)
		}
		if result.Falling == nil || len(result.Falling) != 0 {
			t.Fatalf("Falling = %#v, want non-nil empty slice", result.Falling)
		}
	})

	t.Run("Probe4_FaultRollbackPollution", func(t *testing.T) {
		t.Parallel()
		cur := domain.GateState{
			Slots:      map[string]domain.SlotState{"keep": {Op: domain.OpMaxTime, TimeVal: &t0, SetVal: []string{}}},
			Pins:       map[string]domain.TriBool{"ready": domain.TriTrue},
			ResolvedAt: &t0,
		}
		before := cur.Clone()
		_, _, err := domain.ApplyObservations(cur, []domain.SlotObservation{
			{Slot: "new", Op: domain.OpSetUnion, SetItems: []string{"x"}},
			{Slot: "", Op: domain.OpMaxTime},
		}, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{}
		}, t0)
		if err == nil {
			t.Fatal("invalid batch returned nil error")
		}
		requireDeepEqual(t, cur, before, "cur mutated after failed batch")

		state, _, err := domain.ApplyObservations(domain.GateState{}, []domain.SlotObservation{
			{Slot: "review", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`"APPROVED"`)},
			{Slot: "review", Op: domain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`"CHANGES_REQUESTED"`)},
		}, func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{
				Pins:   map[string]domain.TriBool{"ready": domain.TriTrue, "resolved": domain.TriTrue},
				GCWhen: domain.TriTrue,
			}
		}, t0)
		if err != nil {
			t.Fatalf("ApplyObservations conflict pollution: %v", err)
		}
		if !state.Conflict || state.ResolvedAt != nil {
			t.Fatalf("conflict state = %#v, want conflict=true ResolvedAt=nil", state)
		}
		requireDeepEqual(t, state.Pins, map[string]domain.TriBool{
			"ready":    domain.TriUnknown,
			"resolved": domain.TriUnknown,
		}, "conflicted pins downgraded to explicit unknown")
	})

	t.Run("Probe5_InMemorySeamBypasses", func(t *testing.T) {
		t.Parallel()
		obsList := []domain.SlotObservation{
			{Slot: "max_t", Op: domain.OpMaxTime, TimeVal: &t0},
			{Slot: "min_t", Op: domain.OpMinTime, TimeVal: &t0},
			{Slot: "max_n", Op: domain.OpMaxNumber, NumVal: floatPtr(2.5)},
			{Slot: "min_n", Op: domain.OpMinNumber, NumVal: floatPtr(2.5)},
			{Slot: "set", Op: domain.OpSetUnion, SetItems: []string{"b", "a"}},
			{Slot: "rev", Op: domain.OpLatestByRevision, Rev: 2, ValueJSON: []byte(`{"b": 2, "a": 1}`)},
		}
		eval := func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}, GCWhen: domain.TriFalse}
		}
		batchState, batchResult, err := domain.ApplyObservations(domain.GateState{}, obsList, eval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations batch: %v", err)
		}
		var sequential domain.GateState
		for _, obs := range obsList {
			sequential, _, err = domain.ApplyObservations(sequential, []domain.SlotObservation{obs}, eval, t0)
			if err != nil {
				t.Fatalf("ApplyObservations sequential %s: %v", obs.Slot, err)
			}
		}
		requireDeepEqual(t, batchState, sequential, "batch vs sequential convergence")
		if !slices.Equal(batchResult.Rising, []string{"ready"}) {
			t.Fatalf("batch Rising = %v, want [ready]", batchResult.Rising)
		}

		again, againResult, err := domain.ApplyObservations(batchState, obsList, eval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations duplicate batch: %v", err)
		}
		requireDeepEqual(t, again, batchState, "duplicate batch idempotency")
		if len(againResult.Rising) != 0 || len(againResult.Falling) != 0 || len(againResult.Changed) != 0 {
			t.Fatalf("duplicate batch produced edges: %#v", againResult)
		}

		for _, obs := range obsList {
			cur, hasCur := batchState.Slots[obs.Slot]
			direct, directErr := domain.MergeSlot(cur, hasCur, obs)
			if directErr != nil {
				t.Fatalf("MergeSlot direct %s: %v", obs.Slot, directErr)
			}
			requireDeepEqual(t, direct, cur, "direct MergeSlot idempotency "+obs.Slot)
		}

		conflictEval := func(map[string]domain.SlotState) domain.DerivedResult {
			return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": domain.TriTrue}, GCWhen: domain.TriTrue}
		}
		conflicted, conflictResult, err := domain.ApplyObservations(domain.GateState{}, []domain.SlotObservation{
			{Slot: "review", Op: domain.OpLatestByRevision, Rev: 7, ValueJSON: []byte(`"APPROVED"`)},
			{Slot: "review", Op: domain.OpLatestByRevision, Rev: 7, ValueJSON: []byte(`"CHANGES_REQUESTED"`)},
		}, conflictEval, t0)
		if err != nil {
			t.Fatalf("ApplyObservations rev-7 conflict: %v", err)
		}
		if !conflicted.Conflict || !conflictResult.Conflict {
			t.Fatalf("rev-7 conflict = state:%t result:%t, want both true", conflicted.Conflict, conflictResult.Conflict)
		}
		rawState, err := json.Marshal(conflicted)
		if err != nil {
			t.Fatalf("marshal GateState: %v", err)
		}
		var restored domain.GateState
		if err := json.Unmarshal(rawState, &restored); err != nil {
			t.Fatalf("unmarshal GateState: %v", err)
		}
		requireDeepEqual(t, restored, conflicted, "GateState JSON round-trip")
		reviewSlot, ok := restored.Slots["review"]
		if !ok {
			t.Fatalf("restored review slot missing: %s", rawState)
		}
		if !reviewSlot.HasRev || reviewSlot.Rev != 7 || !reviewSlot.Conflict || reviewSlot.ValueJSON != nil || reviewSlot.PayloadDigest != "" {
			t.Fatalf("restored review slot = %#v, want rev=7 conflict=true cleared payload", reviewSlot)
		}
		requireDeepEqual(t, restored.Pins, map[string]domain.TriBool{"ready": domain.TriUnknown}, "restored conflicted pins")

		afterStale, staleResult, err := domain.ApplyObservations(restored, []domain.SlotObservation{
			{Slot: "review", Op: domain.OpLatestByRevision, Rev: 6, ValueJSON: []byte(`"STALE"`)},
		}, conflictEval, t0.Add(time.Hour))
		if err != nil {
			t.Fatalf("ApplyObservations stale rev after restore: %v", err)
		}
		if !afterStale.Conflict || !staleResult.Conflict {
			t.Fatalf("stale rev conflict = state:%t result:%t, want both true", afterStale.Conflict, staleResult.Conflict)
		}
		requireDeepEqual(t, afterStale.Pins, map[string]domain.TriBool{"ready": domain.TriUnknown}, "stale rev conflicted pins")
		staleSlot, ok := afterStale.Slots["review"]
		if !ok {
			t.Fatalf("stale rev review slot missing")
		}
		if !staleSlot.HasRev || staleSlot.Rev != 7 || !staleSlot.Conflict || staleSlot.ValueJSON != nil || staleSlot.PayloadDigest != "" {
			t.Fatalf("stale rev slot = %#v, want rev=7 conflict=true cleared payload", staleSlot)
		}
		rawEdges, err := json.Marshal(staleResult)
		if err != nil {
			t.Fatalf("marshal ApplyResult: %v", err)
		}
		const wantEdges = `{"rising":[],"falling":[],"changed":[],"conflict":true}`
		if string(rawEdges) != wantEdges {
			t.Fatalf("serialized ApplyResult = %s, want %s", rawEdges, wantEdges)
		}
	})
}

func applySlotSequence(t *testing.T, observations []domain.SlotObservation) domain.SlotState {
	t.Helper()
	var cur domain.SlotState
	hasCur := false
	for _, obs := range observations {
		next, err := domain.MergeSlot(cur, hasCur, obs)
		if err != nil {
			t.Fatalf("MergeSlot(%#v): %v", obs, err)
		}
		cur, hasCur = next, true
	}
	return cur
}

func requireDeepEqual[T any](t *testing.T, got, want T, label string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %#v, want %#v", label, got, want)
	}
}

func permutations[T any](items []T) [][]T {
	results := make([][]T, 0)
	current := make([]T, len(items))
	used := make([]bool, len(items))
	var build func(int)
	build = func(depth int) {
		if depth == len(items) {
			copied := make([]T, len(current))
			copy(copied, current)
			results = append(results, copied)
			return
		}
		for i, item := range items {
			if used[i] {
				continue
			}
			used[i] = true
			current[depth] = item
			build(depth + 1)
			used[i] = false
		}
	}
	build(0)
	return results
}

func supplierOrderEval(slots map[string]domain.SlotState) domain.DerivedResult {
	delayAt := slotTime(slots, "delay_at")
	reshipAt := slotTime(slots, "reship_at")
	waybillAt := slotTime(slots, "waybill_at")
	receiptAt := slotTime(slots, "receipt_at")
	carrierStatus := slotString(slots, "carrier_status")

	latestIncidentAt := maxTime(delayAt, reshipAt)
	latestKnown := boolTri(latestIncidentAt != nil)
	receiptMissing := boolTri(receiptAt == nil)
	receiptBeforeIncident := domain.TimeLT(receiptAt, latestIncidentAt)
	isOpen := domain.And(latestKnown, domain.Or(receiptMissing, receiptBeforeIncident))

	reshipKnown := boolTri(reshipAt != nil)
	waybillKnown := boolTri(waybillAt != nil)
	waybillGTE := domain.TimeGTE(waybillAt, reshipAt)
	hasReshipWaybill := domain.And(domain.And(reshipKnown, waybillKnown), waybillGTE)
	awaitingWaybill := domain.And(domain.And(isOpen, reshipKnown), domain.Not(hasReshipWaybill))

	exception := "exception"
	transitBlocked := domain.And(isOpen, domain.StrEq(carrierStatus, &exception))

	receiptKnown := boolTri(receiptAt != nil)
	receiptGTE := domain.TimeGTE(receiptAt, latestIncidentAt)
	resolved := domain.And(domain.And(latestKnown, receiptKnown), receiptGTE)

	return domain.DerivedResult{
		Pins: map[string]domain.TriBool{
			"awaiting_waybill": awaitingWaybill,
			"transit_blocked":  transitBlocked,
			"resolved":         resolved,
		},
		GCWhen: resolved,
	}
}

func doneEval(slots map[string]domain.SlotState) domain.DerivedResult {
	done := false
	if slot, ok := slots["done"]; ok && len(slot.ValueJSON) > 0 {
		var value bool
		if err := json.Unmarshal(slot.ValueJSON, &value); err == nil {
			done = value
		}
	}
	pin := domain.TriFalse
	if done {
		pin = domain.TriTrue
	}
	return domain.DerivedResult{
		Pins:   map[string]domain.TriBool{"done": pin},
		GCWhen: pin,
	}
}

func slotTime(slots map[string]domain.SlotState, name string) *time.Time {
	slot, ok := slots[name]
	if !ok || slot.TimeVal == nil {
		return nil
	}
	value := *slot.TimeVal
	return &value
}

func slotString(slots map[string]domain.SlotState, name string) *string {
	slot, ok := slots[name]
	if !ok || len(slot.ValueJSON) == 0 {
		return nil
	}
	var value string
	if err := json.Unmarshal(slot.ValueJSON, &value); err != nil {
		return nil
	}
	return &value
}

func maxTime(a, b *time.Time) *time.Time {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.Before(*b) {
		return b
	}
	return a
}

func boolTri(value bool) domain.TriBool {
	if value {
		return domain.TriTrue
	}
	return domain.TriFalse
}

func floatPtr(value float64) *float64 {
	return &value
}

func isLowerHexRune(char rune) bool {
	isDigit := char >= '0' && char <= '9'
	isHexLetter := char >= 'a' && char <= 'f'
	return isDigit || isHexLetter
}
