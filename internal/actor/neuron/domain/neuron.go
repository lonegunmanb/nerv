// Package domain implements the pure Speed 0 leaky integrator kernel for NeuronActor.
package domain

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

const (
	defaultMaxEvidenceEntries = 512
	defaultTopK               = 8
)

// NeuronDecisionKind is the deterministic action verdict produced by ApplyEvidence.
type NeuronDecisionKind string

const (
	NeuronDecisionNone               NeuronDecisionKind = "NONE"
	NeuronDecisionFire               NeuronDecisionKind = "FIRE"
	NeuronDecisionSuppressedCooldown NeuronDecisionKind = "SUPPRESSED_COOLDOWN"
	NeuronDecisionRevoked            NeuronDecisionKind = "REVOKED"
)

// NeuronConfig configures leaky integration, bounded evidence retention, and emit cooldown.
type NeuronConfig struct {
	Threshold          float64       `json:"threshold"`
	DecayHalfLife      time.Duration `json:"decay_half_life,omitempty"`
	CooldownMuteFor    time.Duration `json:"cooldown_mute_for,omitempty"`
	MaxEvidenceEntries int           `json:"max_evidence_entries,omitempty"`
	TopK               int           `json:"top_k,omitempty"`
}

// EvidenceEntry is the dual-channel max semilattice state for one EvidenceKey.
type EvidenceEntry struct {
	EvidenceKey string    `json:"evidence_key"`
	MaxPos      float64   `json:"max_pos"`
	MaxNeg      float64   `json:"max_neg"`
	AnchorAt    time.Time `json:"anchor_at"`
	Source      string    `json:"source,omitempty"`
}

// EvidenceInput is one observed evidence contribution for an EvidenceKey.
type EvidenceInput struct {
	EvidenceKey string    `json:"evidence_key"`
	Weight      float64   `json:"weight"`
	AnchorAt    time.Time `json:"anchor_at"`
	Source      string    `json:"source,omitempty"`
}

// EvidenceLineage is a decayed evidence contribution exposed in Top-K lineage.
type EvidenceLineage struct {
	EvidenceKey  string    `json:"evidence_key"`
	MaxPos       float64   `json:"max_pos"`
	MaxNeg       float64   `json:"max_neg"`
	AnchorAt     time.Time `json:"anchor_at"`
	Contribution float64   `json:"contribution"`
	Source       string    `json:"source,omitempty"`
}

// NeuronDecision is the deterministic verdict returned for one evidence application.
type NeuronDecision struct {
	Kind              NeuronDecisionKind `json:"kind"`
	Potential         float64            `json:"potential"`
	CooldownRemaining time.Duration      `json:"cooldown_remaining,omitempty"`
	TopEvidence       []EvidenceLineage  `json:"top_evidence,omitempty"`
}

// NeuronState is the pure value state of a neuron actor.
type NeuronState struct {
	Evidence        map[string]EvidenceEntry `json:"evidence,omitempty"`
	LastFiredAt     *time.Time               `json:"last_fired_at,omitempty"`
	SuppressedCount uint64                   `json:"suppressed_count,omitempty"`
	Revoked         bool                     `json:"revoked,omitempty"`
	AuthzEpoch      uint64                   `json:"authz_epoch,omitempty"`
	UpdatedAt       *time.Time               `json:"updated_at,omitempty"`
}

// Validate reports whether cfg has a finite positive threshold and non-negative bounds.
func (cfg NeuronConfig) Validate() error {
	if math.IsNaN(cfg.Threshold) || math.IsInf(cfg.Threshold, 0) || cfg.Threshold <= 0 {
		return errors.New("neuron: threshold must be finite and positive")
	}
	if cfg.DecayHalfLife < 0 {
		return errors.New("neuron: decay_half_life must be non-negative")
	}
	if cfg.CooldownMuteFor < 0 {
		return errors.New("neuron: cooldown_mute_for must be non-negative")
	}
	if cfg.MaxEvidenceEntries < 0 {
		return errors.New("neuron: max_evidence_entries must be non-negative")
	}
	if cfg.TopK < 0 {
		return errors.New("neuron: top_k must be non-negative")
	}
	return nil
}

// Clone returns a deep copy of the neuron state.
func (st NeuronState) Clone() NeuronState {
	out := NeuronState{
		SuppressedCount: st.SuppressedCount,
		Revoked:         st.Revoked,
		AuthzEpoch:      st.AuthzEpoch,
	}
	if st.Evidence != nil {
		out.Evidence = make(map[string]EvidenceEntry, len(st.Evidence))
		for key, entry := range st.Evidence {
			out.Evidence[key] = entry
		}
	}
	if st.LastFiredAt != nil {
		lastFired := *st.LastFiredAt
		out.LastFiredAt = &lastFired
	}
	if st.UpdatedAt != nil {
		updated := *st.UpdatedAt
		out.UpdatedAt = &updated
	}
	return out
}

// ComputePotential returns the deterministically summed decayed potential at logicalNow.
func ComputePotential(st NeuronState, cfg NeuronConfig, logicalNow time.Time) (float64, error) {
	if err := cfg.Validate(); err != nil {
		return 0, err
	}
	if logicalNow.IsZero() {
		return 0, errors.New("neuron: logical clock must not be zero")
	}
	now := logicalNow.UTC()
	lambda := decayLambda(cfg)
	potential := 0.0
	for _, key := range sortedEvidenceKeys(st.Evidence) {
		potential += decayedContribution(st.Evidence[key], now, lambda)
	}
	return potential, nil
}

// TopKEvidence returns the strongest non-zero decayed evidence lineage at logicalNow.
func TopKEvidence(st NeuronState, cfg NeuronConfig, logicalNow time.Time) ([]EvidenceLineage, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logicalNow.IsZero() {
		return nil, errors.New("neuron: logical clock must not be zero")
	}
	now := logicalNow.UTC()
	lambda := decayLambda(cfg)
	keys := sortedEvidenceKeys(st.Evidence)
	lineage := make([]EvidenceLineage, 0, len(keys))
	for _, key := range keys {
		entry := st.Evidence[key]
		contribution := decayedContribution(entry, now, lambda)
		if contribution == 0 {
			continue
		}
		lineage = append(lineage, EvidenceLineage{
			EvidenceKey:  key,
			MaxPos:       entry.MaxPos,
			MaxNeg:       entry.MaxNeg,
			AnchorAt:     entry.AnchorAt,
			Contribution: contribution,
			Source:       entry.Source,
		})
	}
	slices.SortFunc(lineage, func(a, b EvidenceLineage) int {
		if order := cmp.Compare(math.Abs(b.Contribution), math.Abs(a.Contribution)); order != 0 {
			return order
		}
		return cmp.Compare(a.EvidenceKey, b.EvidenceKey)
	})
	if topK := cfg.effectiveTopK(); len(lineage) > topK {
		lineage = lineage[:topK]
	}
	return lineage, nil
}

// ApplyEvidence merges one evidence input into a cloned state and returns the deterministic decision.
func ApplyEvidence(st NeuronState, cfg NeuronConfig, in EvidenceInput, logicalNow time.Time) (NeuronState, NeuronDecision, error) {
	next := st.Clone()
	if err := cfg.Validate(); err != nil {
		return next, NeuronDecision{}, err
	}
	if logicalNow.IsZero() {
		return next, NeuronDecision{}, errors.New("neuron: logical clock must not be zero")
	}
	if strings.TrimSpace(in.EvidenceKey) == "" {
		return next, NeuronDecision{}, errors.New("neuron: evidence key must not be blank")
	}
	if math.IsNaN(in.Weight) || math.IsInf(in.Weight, 0) {
		return next, NeuronDecision{}, errors.New("neuron: weight must be finite")
	}
	if in.AnchorAt.IsZero() {
		return next, NeuronDecision{}, errors.New("neuron: anchor_at must not be zero")
	}
	if in.Weight == 0 {
		return applyZeroWeight(next, cfg, logicalNow)
	}
	if next.Evidence == nil {
		next.Evidence = make(map[string]EvidenceEntry)
	}
	mergeEvidence(next.Evidence, in)
	trimEvidence(next.Evidence, cfg.effectiveMaxEvidenceEntries())
	now := logicalNow.UTC().Truncate(time.Microsecond)
	next.UpdatedAt = &now
	return decideAfterEvidence(next, cfg, logicalNow, now)
}

// OnRevoke marks the neuron revoked at logicalNow without discarding accumulated evidence.
func OnRevoke(st NeuronState, newAuthzEpoch uint64, logicalNow time.Time) (NeuronState, error) {
	next := st.Clone()
	if logicalNow.IsZero() {
		return next, errors.New("neuron: logical clock must not be zero")
	}
	if newAuthzEpoch < st.AuthzEpoch {
		return next, fmt.Errorf("neuron: authz epoch must not regress from %d to %d", st.AuthzEpoch, newAuthzEpoch)
	}
	now := logicalNow.UTC().Truncate(time.Microsecond)
	next.Revoked = true
	next.AuthzEpoch = newAuthzEpoch
	next.UpdatedAt = &now
	return next, nil
}

func (cfg NeuronConfig) effectiveMaxEvidenceEntries() int {
	if cfg.MaxEvidenceEntries == 0 {
		return defaultMaxEvidenceEntries
	}
	return cfg.MaxEvidenceEntries
}

func (cfg NeuronConfig) effectiveTopK() int {
	if cfg.TopK == 0 {
		return defaultTopK
	}
	return cfg.TopK
}

func decayLambda(cfg NeuronConfig) float64 {
	if cfg.DecayHalfLife <= 0 {
		return 0
	}
	return math.Ln2 / cfg.DecayHalfLife.Seconds()
}

func decayedContribution(entry EvidenceEntry, now time.Time, lambda float64) float64 {
	net := entry.MaxPos - entry.MaxNeg
	if lambda == 0 {
		return net
	}
	elapsed := now.Sub(entry.AnchorAt.UTC()).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	return net * math.Exp(-lambda*elapsed)
}

func sortedEvidenceKeys(evidence map[string]EvidenceEntry) []string {
	keys := make([]string, 0, len(evidence))
	for key := range evidence {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func applyZeroWeight(next NeuronState, cfg NeuronConfig, logicalNow time.Time) (NeuronState, NeuronDecision, error) {
	potential, err := ComputePotential(next, cfg, logicalNow)
	if err != nil {
		return next, NeuronDecision{}, err
	}
	topK, err := TopKEvidence(next, cfg, logicalNow)
	if err != nil {
		return next, NeuronDecision{}, err
	}
	kind := NeuronDecisionNone
	if next.Revoked {
		kind = NeuronDecisionRevoked
	}
	return next, NeuronDecision{Kind: kind, Potential: potential, TopEvidence: topK}, nil
}

func mergeEvidence(evidence map[string]EvidenceEntry, in EvidenceInput) {
	entry, exists := evidence[in.EvidenceKey]
	inAnchor := in.AnchorAt.UTC().Truncate(time.Microsecond)
	if in.Weight > 0 && in.Weight > entry.MaxPos {
		entry.MaxPos = in.Weight
	}
	if in.Weight < 0 && -in.Weight > entry.MaxNeg {
		entry.MaxNeg = -in.Weight
	}
	if !exists || entry.AnchorAt.IsZero() || inAnchor.Before(entry.AnchorAt) {
		entry.AnchorAt = inAnchor
		entry.Source = in.Source
	} else if inAnchor.Equal(entry.AnchorAt) && in.Source != "" &&
		(entry.Source == "" || in.Source < entry.Source) {
		entry.Source = in.Source
	}
	entry.EvidenceKey = in.EvidenceKey
	evidence[in.EvidenceKey] = entry
}

func trimEvidence(evidence map[string]EvidenceEntry, maxEntries int) {
	if len(evidence) <= maxEntries {
		return
	}
	keys := sortedEvidenceKeys(evidence)
	slices.SortFunc(keys, func(a, b string) int {
		anchorA, anchorB := evidence[a].AnchorAt.UTC(), evidence[b].AnchorAt.UTC()
		if anchorA.Before(anchorB) {
			return -1
		}
		if anchorB.Before(anchorA) {
			return 1
		}
		return cmp.Compare(a, b)
	})
	for _, key := range keys[:len(keys)-maxEntries] {
		delete(evidence, key)
	}
}

func decideAfterEvidence(next NeuronState, cfg NeuronConfig, logicalNow, now time.Time) (NeuronState, NeuronDecision, error) {
	potential, err := ComputePotential(next, cfg, logicalNow)
	if err != nil {
		return next, NeuronDecision{}, err
	}
	topK, err := TopKEvidence(next, cfg, logicalNow)
	if err != nil {
		return next, NeuronDecision{}, err
	}
	if next.Revoked {
		return next, NeuronDecision{Kind: NeuronDecisionRevoked, Potential: potential, TopEvidence: topK}, nil
	}
	if potential < cfg.Threshold {
		return next, NeuronDecision{Kind: NeuronDecisionNone, Potential: potential, TopEvidence: topK}, nil
	}
	if suppressed, remaining := cooldownState(next.LastFiredAt, cfg.CooldownMuteFor, now); suppressed {
		next.SuppressedCount++
		return next, NeuronDecision{
			Kind:              NeuronDecisionSuppressedCooldown,
			Potential:         potential,
			CooldownRemaining: remaining,
			TopEvidence:       topK,
		}, nil
	}
	next.LastFiredAt = &now
	return next, NeuronDecision{Kind: NeuronDecisionFire, Potential: potential, TopEvidence: topK}, nil
}

func cooldownState(lastFiredAt *time.Time, muteFor time.Duration, now time.Time) (bool, time.Duration) {
	if lastFiredAt == nil || muteFor <= 0 {
		return false, 0
	}
	elapsed := now.Sub(lastFiredAt.UTC())
	if elapsed < 0 {
		return true, muteFor
	}
	if elapsed < muteFor {
		return true, muteFor - elapsed
	}
	return false, 0
}
