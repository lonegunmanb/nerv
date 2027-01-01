package domain_test

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
)

func TestNeuronDomain_Adversarial(t *testing.T) {
	// Probe 1: permutation_convergence — all 24 arrival orders converge bit-for-bit, absorb retraction, and ignore zero weight.
	// Probe 2: cooldown_throttles_emit_not_evidence — cooldown suppresses emit while absorbing evidence; rollback clamps remaining.
	// Probe 3: revoke_absorbs_without_fire — revoked neurons never fire yet absorb high-weight evidence; OnRevoke guards clock/epoch.
	// Probe 4: invalid_inputs_and_window_bounds — NaN/Inf/config errors, 512-entry trim with older eviction, Clone isolation.
	// Probe 5: purity_and_serialization_seam — JSON state/decision round-trip; hookspurity + full quality gate verified via scripts/check-go-quality.go --full.
	t.Parallel()
	t.Run("permutation_convergence", testPermutationConvergence)
	t.Run("cooldown_throttles_emit_not_evidence", testCooldownThrottlesEmitNotEvidence)
	t.Run("revoke_absorbs_without_fire", testRevokeAbsorbsWithoutFire)
	t.Run("invalid_inputs_and_window_bounds", testInvalidInputsAndWindowBounds)
	t.Run("purity_and_serialization_seam", testPurityAndSerializationSeam)
}

func TestNeuronConfig_Validate(t *testing.T) {
	t.Parallel()
	valid := []domain.NeuronConfig{
		{Threshold: 1},
		{Threshold: 0.001, DecayHalfLife: time.Hour, CooldownMuteFor: time.Minute, MaxEvidenceEntries: 1, TopK: 1},
	}
	for _, cfg := range valid {
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate(%+v) = %v, want nil", cfg, err)
		}
	}
	invalid := []struct {
		name string
		cfg  domain.NeuronConfig
	}{
		{"zero_threshold", domain.NeuronConfig{Threshold: 0}},
		{"negative_threshold", domain.NeuronConfig{Threshold: -1}},
		{"nan_threshold", domain.NeuronConfig{Threshold: math.NaN()}},
		{"pos_inf_threshold", domain.NeuronConfig{Threshold: math.Inf(1)}},
		{"neg_inf_threshold", domain.NeuronConfig{Threshold: math.Inf(-1)}},
		{"negative_half_life", domain.NeuronConfig{Threshold: 1, DecayHalfLife: -time.Second}},
		{"negative_cooldown", domain.NeuronConfig{Threshold: 1, CooldownMuteFor: -time.Second}},
		{"negative_max_entries", domain.NeuronConfig{Threshold: 1, MaxEvidenceEntries: -1}},
		{"negative_top_k", domain.NeuronConfig{Threshold: 1, TopK: -1}},
	}
	for _, tc := range invalid {
		if err := tc.cfg.Validate(); err == nil {
			t.Fatalf("%s: Validate() = nil, want error", tc.name)
		}
	}
}

func TestComputePotential_Decay(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1, DecayHalfLife: 2 * time.Hour}
	st := domain.NeuronState{Evidence: map[string]domain.EvidenceEntry{
		"a": {EvidenceKey: "a", MaxPos: 1.0, AnchorAt: t0},
		"b": {EvidenceKey: "b", MaxPos: 0.8, MaxNeg: 0.3, AnchorAt: t0.Add(time.Hour)},
		"c": {EvidenceKey: "c", MaxPos: 0.5, AnchorAt: t0.Add(3 * time.Hour)},
	}}
	now := t0.Add(2 * time.Hour)
	got, err := domain.ComputePotential(st, cfg, now)
	if err != nil {
		t.Fatalf("ComputePotential error = %v", err)
	}
	want := 0.5 + 0.5*math.Exp(-math.Ln2*0.5) + 0.5
	if math.Abs(got-want) > 1e-12 {
		t.Fatalf("potential = %v, want %v", got, want)
	}
	noDecay := domain.NeuronConfig{Threshold: 1}
	gotNoDecay, err := domain.ComputePotential(st, noDecay, t0.Add(100*time.Hour))
	if err != nil {
		t.Fatalf("ComputePotential(no decay) error = %v", err)
	}
	if math.Abs(gotNoDecay-2.0) > 1e-12 {
		t.Fatalf("no-decay potential = %v, want 2.0", gotNoDecay)
	}
}

func TestComputePotential_DeterministicSumOrder(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1}
	st := domain.NeuronState{Evidence: map[string]domain.EvidenceEntry{
		"a": {EvidenceKey: "a", MaxPos: 1e16, AnchorAt: t0},
		"b": {EvidenceKey: "b", MaxPos: 1.0, AnchorAt: t0},
		"c": {EvidenceKey: "c", MaxNeg: 1e16, AnchorAt: t0},
		"d": {EvidenceKey: "d", MaxPos: 1.0, AnchorAt: t0},
	}}
	// Sorted key order a,b,c,d yields ((1e16 + 1) - 1e16) + 1 == 1 because 1e16+1 rounds to 1e16.
	const want = 1.0
	for i := 0; i < 64; i++ {
		got, err := domain.ComputePotential(st, cfg, t0)
		if err != nil {
			t.Fatalf("iteration %d: ComputePotential error = %v", i, err)
		}
		if got != want {
			t.Fatalf("iteration %d: potential = %v, want %v (map iteration order must not affect sum)", i, got, want)
		}
	}
}

func TestTopKEvidence_OrderingFilteringAndTopK(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1, TopK: 3}
	st := domain.NeuronState{Evidence: map[string]domain.EvidenceEntry{
		"a": {EvidenceKey: "a", MaxPos: 0.5, AnchorAt: t0},
		"b": {EvidenceKey: "b", MaxNeg: 0.5, AnchorAt: t0},
		"c": {EvidenceKey: "c", MaxPos: 0.7, MaxNeg: 0.7, AnchorAt: t0},
		"d": {EvidenceKey: "d", MaxPos: 0.9, AnchorAt: t0},
		"e": {EvidenceKey: "e", MaxNeg: 0.2, AnchorAt: t0},
		"f": {EvidenceKey: "f", MaxPos: 0.1, AnchorAt: t0},
	}}
	got, err := domain.TopKEvidence(st, cfg, t0)
	if err != nil {
		t.Fatalf("TopKEvidence error = %v", err)
	}
	wantKeys := []string{"d", "a", "b"}
	if len(got) != len(wantKeys) {
		t.Fatalf("lineage length = %d, want %d: %+v", len(got), len(wantKeys), got)
	}
	for i, key := range wantKeys {
		if got[i].EvidenceKey != key {
			t.Fatalf("lineage[%d] = %q, want %q", i, got[i].EvidenceKey, key)
		}
	}
	if got[1].Contribution != 0.5 || got[2].Contribution != -0.5 {
		t.Fatalf("tie-broken contributions = %v, %v, want 0.5, -0.5", got[1].Contribution, got[2].Contribution)
	}
	defaultCfg := domain.NeuronConfig{Threshold: 1}
	all, err := domain.TopKEvidence(st, defaultCfg, t0)
	if err != nil {
		t.Fatalf("TopKEvidence(default TopK) error = %v", err)
	}
	if len(all) != 5 {
		t.Fatalf("default TopK returned %d entries, want 5 non-zero entries", len(all))
	}
	many := domain.NeuronState{Evidence: make(map[string]domain.EvidenceEntry, 10)}
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k-%02d", i)
		many.Evidence[key] = domain.EvidenceEntry{EvidenceKey: key, MaxPos: float64(i+1) / 10, AnchorAt: t0}
	}
	topDefault, err := domain.TopKEvidence(many, defaultCfg, t0)
	if err != nil {
		t.Fatalf("TopKEvidence(10 entries, default TopK) error = %v", err)
	}
	if len(topDefault) != 8 {
		t.Fatalf("default TopK length = %d, want 8", len(topDefault))
	}
	if topDefault[0].EvidenceKey != "k-09" || topDefault[7].EvidenceKey != "k-02" {
		t.Fatalf("default TopK order = %q..%q, want k-09..k-02", topDefault[0].EvidenceKey, topDefault[7].EvidenceKey)
	}
}

func TestApplyEvidence_DualChannelSemilattice(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 100}
	state := domain.NeuronState{}
	steps := []struct {
		weight  float64
		wantPos float64
		wantNeg float64
	}{
		{0.9, 0.9, 0},
		{-0.9, 0.9, 0.9},
		{0.4, 0.9, 0.9},
		{-1.2, 0.9, 1.2},
		{1.5, 1.5, 1.2},
		{-0.3, 1.5, 1.2},
	}
	for i, step := range steps {
		next, dec, err := domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
			EvidenceKey: "story:euv",
			Weight:      step.weight,
			AnchorAt:    t0.Add(time.Duration(i) * time.Minute),
			Source:      fmt.Sprintf("src-%d", i),
		}, t0.Add(time.Hour))
		if err != nil {
			t.Fatalf("step %d: ApplyEvidence error = %v", i, err)
		}
		if dec.Kind != domain.NeuronDecisionNone {
			t.Fatalf("step %d: decision = %q, want NONE", i, dec.Kind)
		}
		entry := next.Evidence["story:euv"]
		if entry.MaxPos != step.wantPos || entry.MaxNeg != step.wantNeg {
			t.Fatalf("step %d: channels = (%v, %v), want (%v, %v)", i, entry.MaxPos, entry.MaxNeg, step.wantPos, step.wantNeg)
		}
		if !entry.AnchorAt.Equal(t0) || entry.Source != "src-0" {
			t.Fatalf("step %d: anchor/source = (%v, %q), want (%v, %q)", i, entry.AnchorAt, entry.Source, t0, "src-0")
		}
		state = next
	}
	potential, err := domain.ComputePotential(state, cfg, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("ComputePotential error = %v", err)
	}
	if math.Abs(potential-0.3) > 1e-12 {
		t.Fatalf("net potential = %v, want 0.3", potential)
	}
}

func TestApplyEvidence_EqualAnchorSourceConvergence(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 100}
	events := []domain.EvidenceInput{
		{EvidenceKey: "k", Weight: 0.4, AnchorAt: t0, Source: "z_wire"},
		{EvidenceKey: "k", Weight: 0.6, AnchorAt: t0, Source: "a_official"},
		{EvidenceKey: "k", Weight: -0.5, AnchorAt: t0, Source: ""},
	}
	for i, order := range permutations(events) {
		state := domain.NeuronState{}
		for _, ev := range order {
			next, _, err := domain.ApplyEvidence(state, cfg, ev, t0)
			if err != nil {
				t.Fatalf("order %d: ApplyEvidence error = %v", i, err)
			}
			state = next
		}
		entry := state.Evidence["k"]
		if entry.MaxPos != 0.6 || entry.MaxNeg != 0.5 || entry.Source != "a_official" || !entry.AnchorAt.Equal(t0) {
			t.Fatalf("order %d: entry = %+v, want MaxPos=0.6 MaxNeg=0.5 Source=a_official", i, entry)
		}
	}
	early := domain.EvidenceInput{EvidenceKey: "k", Weight: 0.2, AnchorAt: t0.Add(-time.Minute), Source: ""}
	late := domain.EvidenceInput{EvidenceKey: "k", Weight: 0.8, AnchorAt: t0, Source: "a_late"}
	for _, order := range [][]domain.EvidenceInput{{early, late}, {late, early}} {
		state := domain.NeuronState{}
		for _, ev := range order {
			next, _, err := domain.ApplyEvidence(state, cfg, ev, t0)
			if err != nil {
				t.Fatalf("early-anchor order: ApplyEvidence error = %v", err)
			}
			state = next
		}
		entry := state.Evidence["k"]
		if !entry.AnchorAt.Equal(t0.Add(-time.Minute)) || entry.Source != "" || entry.MaxPos != 0.8 {
			t.Fatalf("early-anchor order: entry = %+v, want earliest anchor with its empty source and MaxPos 0.8", entry)
		}
	}
}

func TestApplyEvidence_NormalizesAnchorToUTC(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	zone := time.FixedZone("UTC+8", 8*3600)
	input := domain.EvidenceInput{EvidenceKey: "k", Weight: 1, AnchorAt: t0.In(zone).Add(123 * time.Nanosecond), Source: "src"}
	cfg := domain.NeuronConfig{Threshold: 10}
	state, _, err := domain.ApplyEvidence(domain.NeuronState{}, cfg, input, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("ApplyEvidence error = %v", err)
	}
	entry := state.Evidence["k"]
	if !entry.AnchorAt.Equal(t0) || entry.AnchorAt.Location() != time.UTC {
		t.Fatalf("anchor = %v (location %v), want UTC truncated %v", entry.AnchorAt, entry.AnchorAt.Location(), t0)
	}
}

func TestApplyEvidence_ThresholdBoundaryAndZeroCooldown(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1.0}
	state, dec, err := domain.ApplyEvidence(domain.NeuronState{}, cfg, domain.EvidenceInput{
		EvidenceKey: "k", Weight: 1.0, AnchorAt: t0, Source: "src",
	}, t0)
	requireDecision(t, dec, err, domain.NeuronDecisionFire, 0)
	if state.LastFiredAt == nil || !state.LastFiredAt.Equal(t0) {
		t.Fatalf("LastFiredAt = %v, want %v", state.LastFiredAt, t0)
	}
	next, dec, err := domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "k", Weight: 0.5, AnchorAt: t0.Add(time.Second), Source: "src2",
	}, t0.Add(time.Second))
	requireDecision(t, dec, err, domain.NeuronDecisionFire, 0)
	if !next.LastFiredAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("LastFiredAt = %v, want %v", next.LastFiredAt, t0.Add(time.Second))
	}
	below, dec, err := domain.ApplyEvidence(domain.NeuronState{}, cfg, domain.EvidenceInput{
		EvidenceKey: "k", Weight: 0.999, AnchorAt: t0, Source: "src",
	}, t0)
	requireDecision(t, dec, err, domain.NeuronDecisionNone, 0)
	if below.LastFiredAt != nil {
		t.Fatal("below-threshold event set LastFiredAt")
	}
	cooldownCfg := domain.NeuronConfig{Threshold: 1.0, CooldownMuteFor: time.Hour}
	oldFire := t0
	prior := domain.NeuronState{
		Evidence:    map[string]domain.EvidenceEntry{"k": {EvidenceKey: "k", MaxPos: 1.0, AnchorAt: t0}},
		LastFiredAt: &oldFire,
	}
	after, dec, err := domain.ApplyEvidence(prior, cooldownCfg, domain.EvidenceInput{
		EvidenceKey: "k", Weight: 0.1, AnchorAt: t0, Source: "src",
	}, t0.Add(time.Hour))
	requireDecision(t, dec, err, domain.NeuronDecisionFire, 0)
	if !after.LastFiredAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("LastFiredAt = %v, want %v", after.LastFiredAt, t0.Add(time.Hour))
	}
}

func TestReadOnlyQueriesDoNotMutateState(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1, DecayHalfLife: time.Hour, TopK: 2}
	fired := t0.Add(time.Minute)
	updated := t0.Add(2 * time.Minute)
	state := domain.NeuronState{
		Evidence: map[string]domain.EvidenceEntry{
			"b": {EvidenceKey: "b", MaxPos: 0.8, AnchorAt: t0.Add(time.Minute), Source: "src-b"},
			"a": {EvidenceKey: "a", MaxNeg: 0.3, AnchorAt: t0, Source: "src-a"},
		},
		LastFiredAt:     &fired,
		SuppressedCount: 2,
		UpdatedAt:       &updated,
	}
	before := state.Clone()
	if _, err := domain.ComputePotential(state, cfg, t0.Add(2*time.Hour)); err != nil {
		t.Fatalf("ComputePotential error = %v", err)
	}
	if _, err := domain.TopKEvidence(state, cfg, t0.Add(2*time.Hour)); err != nil {
		t.Fatalf("TopKEvidence error = %v", err)
	}
	requireEvidenceEqual(t, state.Evidence, before.Evidence)
	requireTimePtrEqual(t, state.LastFiredAt, before.LastFiredAt)
	requireTimePtrEqual(t, state.UpdatedAt, before.UpdatedAt)
	if state.SuppressedCount != before.SuppressedCount || state.Revoked != before.Revoked || state.AuthzEpoch != before.AuthzEpoch {
		t.Fatalf("read-only query mutated state: %+v", state)
	}
}

func testPermutationConvergence(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	now := t0.Add(3 * time.Hour)
	cfg := domain.NeuronConfig{
		Threshold:          10,
		DecayHalfLife:      2 * time.Hour,
		CooldownMuteFor:    24 * time.Hour,
		MaxEvidenceEntries: 512,
		TopK:               8,
	}
	events := []domain.EvidenceInput{
		{EvidenceKey: "story:euv", Weight: 0.9, AnchorAt: t0.Add(10 * time.Minute), Source: "wire_fast"},
		{EvidenceKey: "story:euv", Weight: -0.9, AnchorAt: t0.Add(20 * time.Minute), Source: "official_retraction"},
		{EvidenceKey: "story:supply", Weight: 0.5, AnchorAt: t0.Add(15 * time.Minute), Source: "wire_supply"},
		{EvidenceKey: "story:denial", Weight: -0.6, AnchorAt: t0.Add(5 * time.Minute), Source: "wire_denial"},
	}
	orders := permutations(events)
	if len(orders) != 24 {
		t.Fatalf("permutation count = %d, want 24", len(orders))
	}
	wantEntries := map[string]domain.EvidenceEntry{
		"story:euv":    {EvidenceKey: "story:euv", MaxPos: 0.9, MaxNeg: 0.9, AnchorAt: t0.Add(10 * time.Minute), Source: "wire_fast"},
		"story:supply": {EvidenceKey: "story:supply", MaxPos: 0.5, AnchorAt: t0.Add(15 * time.Minute), Source: "wire_supply"},
		"story:denial": {EvidenceKey: "story:denial", MaxNeg: 0.6, AnchorAt: t0.Add(5 * time.Minute), Source: "wire_denial"},
	}
	lambda := math.Ln2 / cfg.DecayHalfLife.Seconds()
	wantPotential := 0.5*math.Exp(-lambda*now.Sub(t0.Add(15*time.Minute)).Seconds()) -
		0.6*math.Exp(-lambda*now.Sub(t0.Add(5*time.Minute)).Seconds())

	var baseline domain.NeuronState
	var baselinePotential float64
	var baselineTop []domain.EvidenceLineage
	for index, order := range orders {
		state := domain.NeuronState{}
		for _, ev := range order {
			next, dec, err := domain.ApplyEvidence(state, cfg, ev, now)
			if err != nil {
				t.Fatalf("order %d: ApplyEvidence(%s) error = %v", index, ev.EvidenceKey, err)
			}
			if dec.Kind != domain.NeuronDecisionNone {
				t.Fatalf("order %d: decision = %q, want NONE", index, dec.Kind)
			}
			state = next
		}
		requireEvidenceEqual(t, state.Evidence, wantEntries)
		potential, err := domain.ComputePotential(state, cfg, now)
		if err != nil {
			t.Fatalf("order %d: ComputePotential error = %v", index, err)
		}
		if math.Abs(potential-wantPotential) > 1e-12 {
			t.Fatalf("order %d: potential = %v, want %v", index, potential, wantPotential)
		}
		top, err := domain.TopKEvidence(state, cfg, now)
		if err != nil {
			t.Fatalf("order %d: TopKEvidence error = %v", index, err)
		}
		if len(top) != 2 || top[0].EvidenceKey != "story:denial" || top[1].EvidenceKey != "story:supply" {
			t.Fatalf("order %d: top lineage = %+v, want [story:denial story:supply]", index, top)
		}
		if top[0].Contribution >= 0 || top[1].Contribution <= 0 {
			t.Fatalf("order %d: unexpected contribution signs: %+v", index, top)
		}
		if index == 0 {
			baseline = state.Clone()
			baselinePotential = potential
			baselineTop = top
			continue
		}
		if potential != baselinePotential {
			t.Fatalf("order %d: potential %v != baseline %v (bitwise convergence required)", index, potential, baselinePotential)
		}
		requireEvidenceEqual(t, state.Evidence, baseline.Evidence)
		requireLineageEqual(t, top, baselineTop)
	}
	strongRetraction, _, err := domain.ApplyEvidence(baseline, cfg, domain.EvidenceInput{
		EvidenceKey: "story:retracted", Weight: 0.4, AnchorAt: t0.Add(25 * time.Minute), Source: "wire_retracted",
	}, now)
	if err != nil {
		t.Fatalf("ApplyEvidence(retraction positive) error = %v", err)
	}
	strongRetraction, _, err = domain.ApplyEvidence(strongRetraction, cfg, domain.EvidenceInput{
		EvidenceKey: "story:retracted", Weight: -1.5, AnchorAt: t0.Add(26 * time.Minute), Source: "official_denial",
	}, now)
	if err != nil {
		t.Fatalf("ApplyEvidence(retraction negative) error = %v", err)
	}
	topRetracted, err := domain.TopKEvidence(strongRetraction, cfg, now)
	if err != nil {
		t.Fatalf("TopKEvidence(retraction) error = %v", err)
	}
	if len(topRetracted) == 0 || topRetracted[0].EvidenceKey != "story:retracted" || topRetracted[0].Contribution >= 0 {
		t.Fatalf("strong retraction not visible in Top-K: %+v", topRetracted)
	}
	if topRetracted[0].MaxPos != 0.4 || topRetracted[0].MaxNeg != 1.5 {
		t.Fatalf("strong retraction channels = (%v, %v), want (0.4, 1.5)", topRetracted[0].MaxPos, topRetracted[0].MaxNeg)
	}

	beforeZero := baseline.Clone()
	zeroInput := domain.EvidenceInput{EvidenceKey: "story:zero", Weight: 0, AnchorAt: t0.Add(-time.Hour), Source: "zero_probe"}
	afterZero, zeroDecision, err := domain.ApplyEvidence(baseline, cfg, zeroInput, now)
	if err != nil {
		t.Fatalf("zero-weight ApplyEvidence error = %v", err)
	}
	if zeroDecision.Kind != domain.NeuronDecisionNone {
		t.Fatalf("zero-weight decision = %q, want NONE", zeroDecision.Kind)
	}
	if zeroDecision.Potential != baselinePotential {
		t.Fatalf("zero-weight potential = %v, want %v", zeroDecision.Potential, baselinePotential)
	}
	requireLineageEqual(t, zeroDecision.TopEvidence, baselineTop)
	requireEvidenceEqual(t, afterZero.Evidence, beforeZero.Evidence)
	if _, exists := afterZero.Evidence["story:zero"]; exists {
		t.Fatal("zero-weight event created an evidence entry")
	}
	requireTimePtrEqual(t, afterZero.UpdatedAt, beforeZero.UpdatedAt)
	existingZero := domain.EvidenceInput{EvidenceKey: "story:supply", Weight: 0, AnchorAt: t0, Source: "zero_source"}
	afterExistingZero, existingDecision, err := domain.ApplyEvidence(baseline, cfg, existingZero, now)
	if err != nil {
		t.Fatalf("existing zero-weight ApplyEvidence error = %v", err)
	}
	if existingDecision.Kind != domain.NeuronDecisionNone {
		t.Fatalf("existing zero-weight decision = %q, want NONE", existingDecision.Kind)
	}
	requireEvidenceEqual(t, afterExistingZero.Evidence, beforeZero.Evidence)
	requireTimePtrEqual(t, afterExistingZero.UpdatedAt, beforeZero.UpdatedAt)
	lowThreshold := cfg
	lowThreshold.Threshold = 0.01
	above, _, err := domain.ApplyEvidence(domain.NeuronState{}, lowThreshold, events[2], now)
	if err != nil {
		t.Fatalf("threshold-crossing ApplyEvidence error = %v", err)
	}
	if above.LastFiredAt == nil {
		t.Fatal("threshold-crossing event did not fire")
	}
	noFire, noFireDecision, err := domain.ApplyEvidence(above, lowThreshold, zeroInput, now)
	if err != nil {
		t.Fatalf("zero-weight above-threshold ApplyEvidence error = %v", err)
	}
	if noFireDecision.Kind != domain.NeuronDecisionNone {
		t.Fatalf("zero-weight above-threshold decision = %q, want NONE", noFireDecision.Kind)
	}
	if !noFire.LastFiredAt.Equal(*above.LastFiredAt) {
		t.Fatalf("zero-weight event changed LastFiredAt from %v to %v", above.LastFiredAt, noFire.LastFiredAt)
	}
}

func testCooldownThrottlesEmitNotEvidence(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{
		Threshold:          1.0,
		DecayHalfLife:      0,
		CooldownMuteFor:    24 * time.Hour,
		MaxEvidenceEntries: 512,
		TopK:               8,
	}
	state := domain.NeuronState{}
	state, dec, err := domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:euv", Weight: 2.0, AnchorAt: t0, Source: "wire",
	}, t0)
	requireDecision(t, dec, err, domain.NeuronDecisionFire, 0)
	if state.LastFiredAt == nil || !state.LastFiredAt.Equal(t0) || state.SuppressedCount != 0 {
		t.Fatalf("first fire state = %+v", state)
	}
	t1 := t0.Add(time.Hour)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:euv", Weight: -0.3, AnchorAt: t0.Add(30 * time.Minute), Source: "retraction",
	}, t1)
	requireDecision(t, dec, err, domain.NeuronDecisionSuppressedCooldown, 23*time.Hour)
	if state.SuppressedCount != 1 {
		t.Fatalf("SuppressedCount = %d, want 1", state.SuppressedCount)
	}
	entry := state.Evidence["story:euv"]
	if entry.MaxPos != 2.0 || entry.MaxNeg != 0.3 || !entry.AnchorAt.Equal(t0) || entry.Source != "wire" {
		t.Fatalf("cooldown evidence = %+v, want absorbed MaxNeg=0.3 with earliest anchor/source", entry)
	}
	if !state.LastFiredAt.Equal(t0) {
		t.Fatalf("cooldown overwrote LastFiredAt = %v, want %v", state.LastFiredAt, t0)
	}
	t2 := t0.Add(2 * time.Hour)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:other", Weight: 0.5, AnchorAt: t0.Add(90 * time.Minute), Source: "wire_other",
	}, t2)
	requireDecision(t, dec, err, domain.NeuronDecisionSuppressedCooldown, 22*time.Hour)
	if state.SuppressedCount != 2 {
		t.Fatalf("SuppressedCount = %d, want 2", state.SuppressedCount)
	}
	if other, exists := state.Evidence["story:other"]; !exists || other.MaxPos != 0.5 {
		t.Fatalf("positive cooldown evidence not absorbed: %+v", other)
	}
	t3 := t0.Add(3 * time.Hour)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:euv", Weight: -0.4, AnchorAt: t0.Add(2*time.Hour + 30*time.Minute), Source: "retraction_2",
	}, t3)
	requireDecision(t, dec, err, domain.NeuronDecisionSuppressedCooldown, 21*time.Hour)
	if state.SuppressedCount != 3 {
		t.Fatalf("SuppressedCount = %d, want 3", state.SuppressedCount)
	}
	if entry := state.Evidence["story:euv"]; entry.MaxNeg != 0.4 || entry.MaxPos != 2.0 {
		t.Fatalf("stronger cooldown retraction not absorbed: %+v", entry)
	}
	rollback := t0.Add(-time.Hour)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:rollback", Weight: 0.1, AnchorAt: rollback, Source: "wire_rollback",
	}, rollback)
	requireDecision(t, dec, err, domain.NeuronDecisionSuppressedCooldown, cfg.CooldownMuteFor)
	if state.SuppressedCount != 4 {
		t.Fatalf("SuppressedCount = %d, want 4", state.SuppressedCount)
	}
	if _, exists := state.Evidence["story:rollback"]; !exists {
		t.Fatal("clock rollback evidence was not absorbed")
	}
	if !state.LastFiredAt.Equal(t0) {
		t.Fatalf("clock rollback changed LastFiredAt = %v, want %v", state.LastFiredAt, t0)
	}
	almost := t0.Add(cfg.CooldownMuteFor - time.Second)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:almost", Weight: 0.1, AnchorAt: almost, Source: "wire_almost",
	}, almost)
	requireDecision(t, dec, err, domain.NeuronDecisionSuppressedCooldown, time.Second)
	if state.SuppressedCount != 5 {
		t.Fatalf("SuppressedCount = %d, want 5", state.SuppressedCount)
	}
	expired := t0.Add(cfg.CooldownMuteFor)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:expired", Weight: 0.1, AnchorAt: expired, Source: "wire_expired",
	}, expired)
	requireDecision(t, dec, err, domain.NeuronDecisionFire, 0)
	if !state.LastFiredAt.Equal(expired) || state.SuppressedCount != 5 {
		t.Fatalf("post-cooldown fire state = %+v, want LastFiredAt=%v SuppressedCount=5", state, expired)
	}
	below := expired.Add(time.Hour)
	state, dec, err = domain.ApplyEvidence(state, cfg, domain.EvidenceInput{
		EvidenceKey: "story:collapse", Weight: -10.0, AnchorAt: below, Source: "official_denial",
	}, below)
	requireDecision(t, dec, err, domain.NeuronDecisionNone, 0)
	if state.SuppressedCount != 5 {
		t.Fatalf("below-threshold cooldown SuppressedCount = %d, want 5", state.SuppressedCount)
	}
	if entry := state.Evidence["story:collapse"]; entry.MaxNeg != 10.0 {
		t.Fatalf("below-threshold evidence not absorbed: %+v", entry)
	}
}

func testRevokeAbsorbsWithoutFire(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{Threshold: 1.0, DecayHalfLife: 0, CooldownMuteFor: time.Hour}
	base := domain.NeuronState{
		Evidence: map[string]domain.EvidenceEntry{
			"story:euv": {EvidenceKey: "story:euv", MaxPos: 2.0, AnchorAt: t0, Source: "wire"},
		},
		AuthzEpoch: 3,
	}
	if _, err := domain.OnRevoke(base, 4, time.Time{}); err == nil {
		t.Fatal("OnRevoke(zero logicalNow) = nil, want error")
	}
	if _, err := domain.OnRevoke(base, 2, t0); err == nil {
		t.Fatal("OnRevoke(epoch regression) = nil, want error")
	}
	if base.Revoked || base.AuthzEpoch != 3 || base.UpdatedAt != nil {
		t.Fatalf("failed OnRevoke mutated input state: %+v", base)
	}
	revokedAt := t0.Add(time.Minute)
	revoked, err := domain.OnRevoke(base, 5, revokedAt)
	if err != nil {
		t.Fatalf("OnRevoke error = %v", err)
	}
	if !revoked.Revoked || revoked.AuthzEpoch != 5 || revoked.UpdatedAt == nil || !revoked.UpdatedAt.Equal(revokedAt) {
		t.Fatalf("revoked state = %+v, want Revoked=true AuthzEpoch=5 UpdatedAt=%v", revoked, revokedAt)
	}
	requireEvidenceEqual(t, revoked.Evidence, base.Evidence)
	if base.Revoked || base.AuthzEpoch != 3 || base.UpdatedAt != nil {
		t.Fatalf("OnRevoke mutated input state: %+v", base)
	}
	sameEpoch, err := domain.OnRevoke(revoked, 5, revokedAt.Add(time.Second))
	if err != nil || !sameEpoch.Revoked || sameEpoch.AuthzEpoch != 5 {
		t.Fatalf("OnRevoke(equal epoch) = (%+v, %v), want revoked with epoch 5", sameEpoch, err)
	}
	t1 := revokedAt.Add(time.Hour)
	next, dec, err := domain.ApplyEvidence(revoked, cfg, domain.EvidenceInput{
		EvidenceKey: "story:high", Weight: 10.0, AnchorAt: t1, Source: "wire_high",
	}, t1)
	requireDecision(t, dec, err, domain.NeuronDecisionRevoked, 0)
	if next.LastFiredAt != nil {
		t.Fatalf("revoked neuron set LastFiredAt = %v", next.LastFiredAt)
	}
	if entry := next.Evidence["story:high"]; entry.MaxPos != 10.0 {
		t.Fatalf("revoked neuron dropped high-weight evidence: %+v", entry)
	}
	if dec.Potential != 12.0 {
		t.Fatalf("revoked potential = %v, want 12.0", dec.Potential)
	}
	beforeZero := next.Clone()
	zeroState, zeroDecision, err := domain.ApplyEvidence(next, cfg, domain.EvidenceInput{
		EvidenceKey: "story:zero", Weight: 0, AnchorAt: t1, Source: "zero",
	}, t1)
	if err != nil {
		t.Fatalf("zero-weight revoked ApplyEvidence error = %v", err)
	}
	if zeroDecision.Kind != domain.NeuronDecisionRevoked {
		t.Fatalf("zero-weight revoked decision = %q, want REVOKED", zeroDecision.Kind)
	}
	requireEvidenceEqual(t, zeroState.Evidence, beforeZero.Evidence)
	requireTimePtrEqual(t, zeroState.UpdatedAt, beforeZero.UpdatedAt)
}

func testInvalidInputsAndWindowBounds(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	baseCfg := domain.NeuronConfig{Threshold: 1, DecayHalfLife: time.Hour, CooldownMuteFor: time.Minute, MaxEvidenceEntries: 4, TopK: 2}
	baseState := domain.NeuronState{
		Evidence: map[string]domain.EvidenceEntry{
			"k": {EvidenceKey: "k", MaxPos: 1.5, AnchorAt: t0, Source: "src"},
		},
	}
	invalidConfigs := []struct {
		name   string
		mutate func(*domain.NeuronConfig)
	}{
		{"zero_threshold", func(c *domain.NeuronConfig) { c.Threshold = 0 }},
		{"negative_threshold", func(c *domain.NeuronConfig) { c.Threshold = -1 }},
		{"nan_threshold", func(c *domain.NeuronConfig) { c.Threshold = math.NaN() }},
		{"pos_inf_threshold", func(c *domain.NeuronConfig) { c.Threshold = math.Inf(1) }},
		{"neg_inf_threshold", func(c *domain.NeuronConfig) { c.Threshold = math.Inf(-1) }},
		{"negative_half_life", func(c *domain.NeuronConfig) { c.DecayHalfLife = -time.Second }},
		{"negative_cooldown", func(c *domain.NeuronConfig) { c.CooldownMuteFor = -time.Second }},
		{"negative_max_entries", func(c *domain.NeuronConfig) { c.MaxEvidenceEntries = -1 }},
		{"negative_top_k", func(c *domain.NeuronConfig) { c.TopK = -1 }},
	}
	for _, tc := range invalidConfigs {
		cfg := baseCfg
		tc.mutate(&cfg)
		if err := cfg.Validate(); err == nil {
			t.Fatalf("%s: Validate() = nil, want error", tc.name)
		}
		if _, err := domain.ComputePotential(baseState, cfg, t0); err == nil {
			t.Fatalf("%s: ComputePotential() = nil, want error", tc.name)
		}
		if _, err := domain.TopKEvidence(baseState, cfg, t0); err == nil {
			t.Fatalf("%s: TopKEvidence() = nil, want error", tc.name)
		}
		next, dec, err := domain.ApplyEvidence(baseState, cfg, domain.EvidenceInput{EvidenceKey: "new", Weight: 1, AnchorAt: t0}, t0)
		if err == nil {
			t.Fatalf("%s: ApplyEvidence() = nil, want error", tc.name)
		}
		if dec.Kind != "" {
			t.Fatalf("%s: failed decision = %+v, want zero", tc.name, dec)
		}
		requireEvidenceEqual(t, next.Evidence, baseState.Evidence)
	}
	invalidInputs := []struct {
		name string
		in   domain.EvidenceInput
		now  time.Time
	}{
		{"nan_weight", domain.EvidenceInput{EvidenceKey: "k", Weight: math.NaN(), AnchorAt: t0}, t0},
		{"pos_inf_weight", domain.EvidenceInput{EvidenceKey: "k", Weight: math.Inf(1), AnchorAt: t0}, t0},
		{"neg_inf_weight", domain.EvidenceInput{EvidenceKey: "k", Weight: math.Inf(-1), AnchorAt: t0}, t0},
		{"blank_key", domain.EvidenceInput{EvidenceKey: "", Weight: 1, AnchorAt: t0}, t0},
		{"whitespace_key", domain.EvidenceInput{EvidenceKey: " \t\n", Weight: 1, AnchorAt: t0}, t0},
		{"zero_anchor", domain.EvidenceInput{EvidenceKey: "k", Weight: 1}, t0},
		{"zero_clock", domain.EvidenceInput{EvidenceKey: "k", Weight: 1, AnchorAt: t0}, time.Time{}},
	}
	for _, tc := range invalidInputs {
		next, dec, err := domain.ApplyEvidence(baseState, baseCfg, tc.in, tc.now)
		if err == nil {
			t.Fatalf("%s: ApplyEvidence() = nil, want error", tc.name)
		}
		if dec.Kind != "" {
			t.Fatalf("%s: failed decision = %+v, want zero", tc.name, dec)
		}
		requireEvidenceEqual(t, next.Evidence, baseState.Evidence)
		requireTimePtrEqual(t, next.UpdatedAt, baseState.UpdatedAt)
	}
	if _, err := domain.ComputePotential(baseState, baseCfg, time.Time{}); err == nil {
		t.Fatal("ComputePotential(zero logicalNow) = nil, want error")
	}
	if _, err := domain.TopKEvidence(baseState, baseCfg, time.Time{}); err == nil {
		t.Fatal("TopKEvidence(zero logicalNow) = nil, want error")
	}
	if _, err := domain.OnRevoke(baseState, 1, time.Time{}); err == nil {
		t.Fatal("OnRevoke(zero logicalNow) = nil, want error")
	}
	if baseState.UpdatedAt != nil || baseState.Evidence["k"].MaxPos != 1.5 {
		t.Fatalf("error paths mutated base state: %+v", baseState)
	}

	defaultCfg := domain.NeuronConfig{Threshold: 100000}
	state := domain.NeuronState{}
	now := t0.Add(24 * time.Hour)
	for i := 0; i < 520; i++ {
		key := fmt.Sprintf("k-%03d", i)
		next, dec, err := domain.ApplyEvidence(state, defaultCfg, domain.EvidenceInput{
			EvidenceKey: key, Weight: 1, AnchorAt: t0.Add(time.Duration(i) * time.Second), Source: fmt.Sprintf("src-%03d", i),
		}, now)
		if err != nil {
			t.Fatalf("default-window i=%d: ApplyEvidence error = %v", i, err)
		}
		if dec.Kind != domain.NeuronDecisionNone {
			t.Fatalf("default-window i=%d: decision = %q, want NONE", i, dec.Kind)
		}
		state = next
	}
	if len(state.Evidence) != 512 {
		t.Fatalf("default MaxEvidenceEntries retained %d entries, want 512", len(state.Evidence))
	}

	trimCfg := domain.NeuronConfig{Threshold: 10000, MaxEvidenceEntries: 512, TopK: 8}
	trimState := domain.NeuronState{}
	for i := 0; i < 600; i++ {
		key := fmt.Sprintf("k-%03d", i)
		next, _, err := domain.ApplyEvidence(trimState, trimCfg, domain.EvidenceInput{
			EvidenceKey: key, Weight: 1, AnchorAt: t0.Add(time.Duration(i) * time.Second), Source: fmt.Sprintf("src-%03d", i),
		}, now)
		if err != nil {
			t.Fatalf("trim i=%d: ApplyEvidence error = %v", i, err)
		}
		trimState = next
	}
	if len(trimState.Evidence) != 512 {
		t.Fatalf("trim retained %d entries, want 512", len(trimState.Evidence))
	}
	if _, exists := trimState.Evidence["k-087"]; exists {
		t.Fatal("oldest key k-087 should have been evicted")
	}
	for _, key := range []string{"k-088", "k-599"} {
		if _, exists := trimState.Evidence[key]; !exists {
			t.Fatalf("key %s missing after trim", key)
		}
	}
	beforeOlder := trimState.Clone()
	laterNow := now.Add(time.Hour)
	older, dec, err := domain.ApplyEvidence(trimState, trimCfg, domain.EvidenceInput{
		EvidenceKey: "k-old", Weight: 5, AnchorAt: t0.Add(-time.Hour), Source: "src-old",
	}, laterNow)
	if err != nil {
		t.Fatalf("older-than-all ApplyEvidence error = %v", err)
	}
	if dec.Kind != domain.NeuronDecisionNone {
		t.Fatalf("older-than-all decision = %q, want NONE", dec.Kind)
	}
	if len(older.Evidence) != 512 {
		t.Fatalf("older-than-all retained %d entries, want 512", len(older.Evidence))
	}
	if _, exists := older.Evidence["k-old"]; exists {
		t.Fatal("older-than-all entry must be evicted immediately")
	}
	requireEvidenceEqual(t, older.Evidence, beforeOlder.Evidence)
	if older.UpdatedAt == nil || !older.UpdatedAt.Equal(laterNow) {
		t.Fatalf("UpdatedAt = %v, want %v", older.UpdatedAt, laterNow)
	}

	tieCfg := domain.NeuronConfig{Threshold: 100, MaxEvidenceEntries: 2}
	tieEvents := []domain.EvidenceInput{
		{EvidenceKey: "c", Weight: 1, AnchorAt: t0},
		{EvidenceKey: "a", Weight: 1, AnchorAt: t0},
		{EvidenceKey: "b", Weight: 1, AnchorAt: t0},
	}
	for i, order := range permutations(tieEvents) {
		state := domain.NeuronState{}
		for _, ev := range order {
			next, _, err := domain.ApplyEvidence(state, tieCfg, ev, t0)
			if err != nil {
				t.Fatalf("tie order %d: ApplyEvidence error = %v", i, err)
			}
			state = next
		}
		if len(state.Evidence) != 2 {
			t.Fatalf("tie order %d: retained %d entries, want 2", i, len(state.Evidence))
		}
		if _, exists := state.Evidence["a"]; exists {
			t.Fatalf("tie order %d: key a should be evicted by (AnchorAt, EvidenceKey) ASC", i)
		}
		if _, okB := state.Evidence["b"]; !okB {
			t.Fatalf("tie order %d: key b missing", i)
		}
		if _, okC := state.Evidence["c"]; !okC {
			t.Fatalf("tie order %d: key c missing", i)
		}
	}

	fired := t0.Add(time.Minute)
	updated := t0.Add(2 * time.Minute)
	orig := domain.NeuronState{
		Evidence: map[string]domain.EvidenceEntry{
			"k": {EvidenceKey: "k", MaxPos: 1.0, MaxNeg: 0.25, AnchorAt: t0, Source: "src"},
		},
		LastFiredAt:     &fired,
		SuppressedCount: 3,
		Revoked:         true,
		AuthzEpoch:      7,
		UpdatedAt:       &updated,
	}
	clone := orig.Clone()
	if clone.LastFiredAt == orig.LastFiredAt || clone.UpdatedAt == orig.UpdatedAt {
		t.Fatal("Clone shared timestamp pointers with the original")
	}
	clone.Evidence["k"] = domain.EvidenceEntry{EvidenceKey: "k", MaxPos: 99, AnchorAt: t0}
	clone.Evidence["new"] = domain.EvidenceEntry{EvidenceKey: "new", MaxPos: 5, AnchorAt: t0}
	*clone.LastFiredAt = t0.Add(10 * time.Hour)
	*clone.UpdatedAt = t0.Add(11 * time.Hour)
	if orig.Evidence["k"].MaxPos != 1.0 {
		t.Fatalf("Clone shared evidence map: original MaxPos = %v", orig.Evidence["k"].MaxPos)
	}
	if _, exists := orig.Evidence["new"]; exists {
		t.Fatal("Clone shared evidence map: new key leaked into original")
	}
	if !orig.LastFiredAt.Equal(fired) || !orig.UpdatedAt.Equal(updated) {
		t.Fatalf("Clone shared timestamp values: LastFiredAt=%v UpdatedAt=%v", orig.LastFiredAt, orig.UpdatedAt)
	}
	zero := domain.NeuronState{}.Clone()
	if zero.Evidence != nil || zero.LastFiredAt != nil || zero.UpdatedAt != nil {
		t.Fatalf("zero Clone = %+v, want nil map and nil pointers", zero)
	}
}

func testPurityAndSerializationSeam(t *testing.T) {
	t.Parallel()
	t0 := neuronBaseTime()
	cfg := domain.NeuronConfig{
		Threshold:          1.0,
		DecayHalfLife:      2 * time.Hour,
		CooldownMuteFor:    24 * time.Hour,
		MaxEvidenceEntries: 512,
		TopK:               8,
	}
	state := domain.NeuronState{}
	events := []struct {
		in  domain.EvidenceInput
		now time.Time
	}{
		{domain.EvidenceInput{EvidenceKey: "story:euv", Weight: 2.0, AnchorAt: t0, Source: "wire"}, t0},
		{domain.EvidenceInput{EvidenceKey: "story:euv", Weight: -0.4, AnchorAt: t0.Add(30 * time.Minute), Source: "retraction"}, t0.Add(time.Hour)},
		{domain.EvidenceInput{EvidenceKey: "story:supply", Weight: 0.5, AnchorAt: t0.Add(90 * time.Minute), Source: "wire_supply"}, t0.Add(2 * time.Hour)},
	}
	var lastDecision domain.NeuronDecision
	for i, ev := range events {
		next, dec, err := domain.ApplyEvidence(state, cfg, ev.in, ev.now)
		if err != nil {
			t.Fatalf("event %d: ApplyEvidence error = %v", i, err)
		}
		state = next
		lastDecision = dec
	}
	if state.LastFiredAt == nil || state.SuppressedCount == 0 {
		t.Fatalf("fixture should exercise fire and cooldown: %+v", state)
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("json.Marshal(state) error = %v", err)
	}
	var restored domain.NeuronState
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatalf("json.Unmarshal(state) error = %v", err)
	}
	now := t0.Add(3 * time.Hour)
	wantPotential, err := domain.ComputePotential(state, cfg, now)
	if err != nil {
		t.Fatalf("ComputePotential(state) error = %v", err)
	}
	gotPotential, err := domain.ComputePotential(restored, cfg, now)
	if err != nil {
		t.Fatalf("ComputePotential(restored) error = %v", err)
	}
	if gotPotential != wantPotential {
		t.Fatalf("potential after JSON round-trip = %v, want %v", gotPotential, wantPotential)
	}
	wantTop, err := domain.TopKEvidence(state, cfg, now)
	if err != nil {
		t.Fatalf("TopKEvidence(state) error = %v", err)
	}
	gotTop, err := domain.TopKEvidence(restored, cfg, now)
	if err != nil {
		t.Fatalf("TopKEvidence(restored) error = %v", err)
	}
	requireLineageEqual(t, gotTop, wantTop)
	requireEvidenceEqual(t, restored.Evidence, state.Evidence)
	requireTimePtrEqual(t, restored.LastFiredAt, state.LastFiredAt)
	requireTimePtrEqual(t, restored.UpdatedAt, state.UpdatedAt)
	if restored.SuppressedCount != state.SuppressedCount || restored.Revoked != state.Revoked || restored.AuthzEpoch != state.AuthzEpoch {
		t.Fatalf("scalar state diverged after JSON round-trip: got %+v want %+v", restored, state)
	}
	decRaw, err := json.Marshal(lastDecision)
	if err != nil {
		t.Fatalf("json.Marshal(decision) error = %v", err)
	}
	var restoredDecision domain.NeuronDecision
	if err := json.Unmarshal(decRaw, &restoredDecision); err != nil {
		t.Fatalf("json.Unmarshal(decision) error = %v", err)
	}
	if restoredDecision.Kind != lastDecision.Kind || restoredDecision.Potential != lastDecision.Potential || restoredDecision.CooldownRemaining != lastDecision.CooldownRemaining {
		t.Fatalf("decision diverged after JSON round-trip: got %+v want %+v", restoredDecision, lastDecision)
	}
	requireLineageEqual(t, restoredDecision.TopEvidence, lastDecision.TopEvidence)
	continued, continuedDec, err := domain.ApplyEvidence(restored, cfg, domain.EvidenceInput{
		EvidenceKey: "story:after_restart", Weight: 1.0, AnchorAt: now, Source: "wire_after",
	}, now)
	if err != nil {
		t.Fatalf("ApplyEvidence(restored) error = %v", err)
	}
	if _, exists := continued.Evidence["story:after_restart"]; !exists {
		t.Fatal("restored state did not absorb new evidence")
	}
	requireDecision(t, continuedDec, nil, domain.NeuronDecisionSuppressedCooldown, 21*time.Hour)
	emptyRaw, err := json.Marshal(domain.NeuronState{})
	if err != nil {
		t.Fatalf("json.Marshal(zero state) error = %v", err)
	}
	var empty domain.NeuronState
	if err := json.Unmarshal(emptyRaw, &empty); err != nil {
		t.Fatalf("json.Unmarshal(zero state) error = %v", err)
	}
	emptyPotential, err := domain.ComputePotential(empty, cfg, now)
	if err != nil || emptyPotential != 0 {
		t.Fatalf("zero state potential = (%v, %v), want (0, nil)", emptyPotential, err)
	}
	emptyTop, err := domain.TopKEvidence(empty, cfg, now)
	if err != nil || len(emptyTop) != 0 {
		t.Fatalf("zero state top lineage = (%+v, %v), want empty", emptyTop, err)
	}
}

func neuronBaseTime() time.Time {
	return time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
}

func permutations[T any](items []T) [][]T {
	if len(items) == 0 {
		return [][]T{{}}
	}
	out := make([][]T, 0)
	for i := range items {
		rest := make([]T, 0, len(items)-1)
		rest = append(rest, items[:i]...)
		rest = append(rest, items[i+1:]...)
		for _, tail := range permutations(rest) {
			order := make([]T, 0, len(items))
			order = append(order, items[i])
			order = append(order, tail...)
			out = append(out, order)
		}
	}
	return out
}

func requireDecision(t *testing.T, dec domain.NeuronDecision, err error, wantKind domain.NeuronDecisionKind, wantRemaining time.Duration) {
	t.Helper()
	if err != nil {
		t.Fatalf("ApplyEvidence error = %v, want nil", err)
	}
	if dec.Kind != wantKind {
		t.Fatalf("decision kind = %q, want %q (potential=%v)", dec.Kind, wantKind, dec.Potential)
	}
	if dec.CooldownRemaining != wantRemaining {
		t.Fatalf("cooldown remaining = %v, want %v", dec.CooldownRemaining, wantRemaining)
	}
}

func requireEvidenceEqual(t *testing.T, got, want map[string]domain.EvidenceEntry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("evidence length = %d, want %d", len(got), len(want))
	}
	for key, wantEntry := range want {
		gotEntry, ok := got[key]
		if !ok {
			t.Fatalf("evidence key %q missing", key)
		}
		if gotEntry.EvidenceKey != wantEntry.EvidenceKey || gotEntry.MaxPos != wantEntry.MaxPos ||
			gotEntry.MaxNeg != wantEntry.MaxNeg || gotEntry.Source != wantEntry.Source ||
			!gotEntry.AnchorAt.Equal(wantEntry.AnchorAt) {
			t.Fatalf("evidence %q = %+v, want %+v", key, gotEntry, wantEntry)
		}
	}
}

func requireLineageEqual(t *testing.T, got, want []domain.EvidenceLineage) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("lineage length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.EvidenceKey != w.EvidenceKey || g.MaxPos != w.MaxPos || g.MaxNeg != w.MaxNeg ||
			g.Contribution != w.Contribution || g.Source != w.Source || !g.AnchorAt.Equal(w.AnchorAt) {
			t.Fatalf("lineage[%d] = %+v, want %+v", i, g, w)
		}
	}
}

func requireTimePtrEqual(t *testing.T, got, want *time.Time) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("time pointer nil mismatch: got=%v want=%v", got, want)
	}
	if got != nil && !got.Equal(*want) {
		t.Fatalf("time = %v, want %v", *got, *want)
	}
}
