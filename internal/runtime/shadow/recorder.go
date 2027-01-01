// Package shadow records side-effect free primary-vs-shadow judge comparisons.
package shadow

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	// MaxDiffHistory bounds the number of retained comparison records per (unit, shadow judge).
	MaxDiffHistory = 100
	// StateActorType is the state-manager actor type used for shadow reconciliation state.
	StateActorType = "judge_shadow"
	// StateKey is the state manager key holding a ShadowSummary document.
	StateKey = "shadow_summary"
)

// ShadowSummary is the durable cumulative reconciliation summary for one
// (unit, shadow judge) pair. Derived floats are recomputed deterministically
// from the integer totals on every read to avoid cross-restart drift.
type ShadowSummary struct {
	UnitID                string             `json:"unit_id"`
	ShadowJudge           string             `json:"shadow_judge"`
	TotalCompared         int64              `json:"total_compared"`
	AgreedCount           int64              `json:"agreed_count"`
	DisagreedCount        int64              `json:"disagreed_count"`
	AgreementRate         float64            `json:"agreement_rate"`
	TotalPrimaryLatencyMS int64              `json:"total_primary_latency_ms"`
	TotalShadowLatencyMS  int64              `json:"total_shadow_latency_ms"`
	AvgPrimaryLatencyMS   float64            `json:"avg_primary_latency_ms"`
	AvgShadowLatencyMS    float64            `json:"avg_shadow_latency_ms"`
	TotalShadowCostUSD    float64            `json:"total_shadow_cost_usd"`
	Diffs                 []ShadowDiffRecord `json:"diffs"`
}

// ShadowDiffRecord is one primary-vs-shadow comparison sample.
type ShadowDiffRecord struct {
	UnitID           string                `json:"unit_id"`
	ShadowJudge      string                `json:"shadow_judge"`
	PrimaryJudge     string                `json:"primary_judge"`
	ResourceKey      string                `json:"resource_key,omitempty"`
	EventID          string                `json:"event_id,omitempty"`
	Agreed           bool                  `json:"agreed"`
	PrimaryOutcome   protocol.JudgeOutcome `json:"primary_outcome"`
	ShadowOutcome    protocol.JudgeOutcome `json:"shadow_outcome"`
	PrimarySummary   string                `json:"primary_summary"`
	ShadowSummary    string                `json:"shadow_summary"`
	PrimaryLatencyMS int64                 `json:"primary_latency_ms"`
	ShadowLatencyMS  int64                 `json:"shadow_latency_ms"`
	ShadowCostUSD    float64               `json:"shadow_cost_usd"`
	ObservedAt       time.Time             `json:"observed_at"`
}

// Recorder persists shadow reconciliation summaries and bounded diff samples.
type Recorder struct {
	store store.Store

	mu   sync.Mutex
	sems map[string]chan struct{}
}

// NewRecorder constructs a Recorder backed by the database independent store.
func NewRecorder(st store.Store) *Recorder {
	return &Recorder{store: st, sems: make(map[string]chan struct{})}
}

// CompareOutcomes deterministically classifies agreement between a primary and
// shadow judge result envelope across all three answer families.
func CompareOutcomes(primary, shadow protocol.JudgeResultEnvelope) (agreed bool, primarySummary, shadowSummary string) {
	primarySummary = summarizeOutcome(primary)
	shadowSummary = summarizeOutcome(shadow)
	if primary.Outcome != protocol.JudgeOutcomeAnswered ||
		shadow.Outcome != protocol.JudgeOutcomeAnswered ||
		primary.Answer == nil || shadow.Answer == nil {
		return primary.Outcome == shadow.Outcome, primarySummary, shadowSummary
	}
	pFamily := answerFamilyOf(primary.Answer)
	sFamily := answerFamilyOf(shadow.Answer)
	if pFamily == answerFamilyNone || sFamily == answerFamilyNone || pFamily != sFamily {
		return false, primarySummary, shadowSummary
	}
	switch pFamily {
	case answerFamilyClass:
		return primary.Answer.Class.TopLabel == shadow.Answer.Class.TopLabel, primarySummary, shadowSummary
	case answerFamilyProb:
		return compareProbAnswers(primary.Answer.Prob, shadow.Answer.Prob), primarySummary, shadowSummary
	case answerFamilyScore:
		p := primary.Answer.Score
		s := shadow.Answer.Score
		return p.Kind == s.Kind && math.Abs(p.Value-s.Value) <= 0.5, primarySummary, shadowSummary
	default:
		return false, primarySummary, shadowSummary
	}
}

type answerFamily int

const (
	answerFamilyNone answerFamily = iota
	answerFamilyProb
	answerFamilyClass
	answerFamilyScore
)

func answerFamilyOf(answer *protocol.JudgeAnswer) answerFamily {
	if answer == nil {
		return answerFamilyNone
	}
	switch {
	case answer.Prob != nil:
		return answerFamilyProb
	case answer.Class != nil:
		return answerFamilyClass
	case answer.Score != nil:
		return answerFamilyScore
	default:
		return answerFamilyNone
	}
}

func probBand(probability float64) string {
	switch {
	case probability < 0.35:
		return "no"
	case probability > 0.65:
		return "yes"
	default:
		return "uncertain"
	}
}

func compareProbAnswers(primary, shadow *protocol.ProbAnswer) bool {
	if primary == nil || shadow == nil {
		return false
	}
	primarySingle := primary.Prob != nil && len(primary.Probs) == 0
	shadowSingle := shadow.Prob != nil && len(shadow.Probs) == 0
	primaryMulti := primary.Prob == nil && len(primary.Probs) > 0
	shadowMulti := shadow.Prob == nil && len(shadow.Probs) > 0
	switch {
	case primarySingle && shadowSingle:
		return probBand(*primary.Prob) == probBand(*shadow.Prob)
	case primaryMulti && shadowMulti:
		if len(primary.Probs) != len(shadow.Probs) {
			return false
		}
		for key, primaryValue := range primary.Probs {
			shadowValue, found := shadow.Probs[key]
			if !found || probBand(primaryValue) != probBand(shadowValue) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func summarizeOutcome(env protocol.JudgeResultEnvelope) string {
	if env.Answer != nil && env.Outcome == protocol.JudgeOutcomeAnswered {
		switch answerFamilyOf(env.Answer) {
		case answerFamilyClass:
			return "class:" + env.Answer.Class.TopLabel
		case answerFamilyProb:
			p := env.Answer.Prob
			if p.Prob != nil && len(p.Probs) == 0 {
				return fmt.Sprintf("prob:%.4f(%s)", *p.Prob, probBand(*p.Prob))
			}
			keys := make([]string, 0, len(p.Probs))
			for key := range p.Probs {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			parts := make([]string, 0, len(keys))
			for _, key := range keys {
				value := p.Probs[key]
				parts = append(parts, fmt.Sprintf("%s=%.4f(%s)", key, value, probBand(value)))
			}
			return "prob{" + strings.Join(parts, ",") + "}"
		case answerFamilyScore:
			s := env.Answer.Score
			return fmt.Sprintf("score:%s(%.4f)", s.Kind, s.Value)
		}
	}
	return "outcome:" + string(env.Outcome)
}

// RecordComparison atomically updates the cumulative summary and bounded diff
// history for the record's (unit, shadow judge) pair.
func (r *Recorder) RecordComparison(ctx context.Context, rec ShadowDiffRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || r.store == nil {
		return errors.New("shadow: recorder store unavailable")
	}
	if strings.TrimSpace(rec.UnitID) == "" || strings.TrimSpace(rec.ShadowJudge) == "" {
		return fmt.Errorf("%w: unit_id and shadow_judge are required", store.ErrInvalidArgument)
	}
	key := encodeShadowKey(rec.UnitID, rec.ShadowJudge)
	sem := r.keySemaphore(key)
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	sm, err := r.store.StateManager(StateActorType, key)
	if err != nil {
		return fmt.Errorf("shadow: open state manager: %w", err)
	}
	var summary ShadowSummary
	if getErr := sm.Get(ctx, StateKey, &summary); getErr != nil && !errors.Is(getErr, actorrt.ErrStateNotFound) {
		return fmt.Errorf("shadow: read summary: %w", getErr)
	}
	if summary.UnitID == "" {
		summary.UnitID = rec.UnitID
	}
	if summary.ShadowJudge == "" {
		summary.ShadowJudge = rec.ShadowJudge
	}
	if rec.ObservedAt.IsZero() {
		rec.ObservedAt = time.Now().UTC()
	}
	summary.TotalCompared++
	if rec.Agreed {
		summary.AgreedCount++
	} else {
		summary.DisagreedCount++
	}
	summary.TotalPrimaryLatencyMS += rec.PrimaryLatencyMS
	summary.TotalShadowLatencyMS += rec.ShadowLatencyMS
	summary.TotalShadowCostUSD += rec.ShadowCostUSD
	summary.Diffs = append(summary.Diffs, rec)
	if len(summary.Diffs) > MaxDiffHistory {
		trimmed := make([]ShadowDiffRecord, MaxDiffHistory)
		copy(trimmed, summary.Diffs[len(summary.Diffs)-MaxDiffHistory:])
		summary.Diffs = trimmed
	}
	finalizeSummary(&summary)
	if err := sm.Set(ctx, StateKey, summary); err != nil {
		return fmt.Errorf("shadow: stage summary: %w", err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("shadow: save summary: %w", err)
	}
	return nil
}

// ListSummaries returns summaries for the supplied authenticated unit IDs.
func (r *Recorder) ListSummaries(ctx context.Context, unitIDs []string) ([]ShadowSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r == nil || r.store == nil {
		return nil, errors.New("shadow: recorder store unavailable")
	}
	allowed := make(map[string]struct{}, len(unitIDs))
	for _, id := range unitIDs {
		if strings.TrimSpace(id) != "" {
			allowed[id] = struct{}{}
		}
	}
	out := make([]ShadowSummary, 0)
	if len(allowed) == 0 {
		return out, nil
	}
	actors, err := r.store.ListActors(ctx, StateActorType)
	if err != nil {
		return nil, fmt.Errorf("shadow: list actors: %w", err)
	}
	for _, actorID := range actors {
		unitID, shadowJudge, ok := decodeShadowKey(actorID)
		if !ok {
			continue
		}
		if _, permitted := allowed[unitID]; !permitted {
			continue
		}
		sm, err := r.store.StateManager(StateActorType, actorID)
		if err != nil {
			return nil, fmt.Errorf("shadow: open state manager: %w", err)
		}
		var summary ShadowSummary
		if getErr := sm.Get(ctx, StateKey, &summary); getErr != nil {
			if errors.Is(getErr, actorrt.ErrStateNotFound) {
				continue
			}
			return nil, fmt.Errorf("shadow: read summary: %w", getErr)
		}
		summary.UnitID = unitID
		summary.ShadowJudge = shadowJudge
		finalizeSummary(&summary)
		out = append(out, summary)
	}
	slices.SortFunc(out, func(a, b ShadowSummary) int {
		if diff := strings.Compare(a.UnitID, b.UnitID); diff != 0 {
			return diff
		}
		return strings.Compare(a.ShadowJudge, b.ShadowJudge)
	})
	return out, nil
}

// ListDiffs returns up to limit most recent comparison records for a unit,
// optionally restricted to one shadow judge.
func (r *Recorder) ListDiffs(ctx context.Context, unitID, shadowJudge string, limit int) ([]ShadowDiffRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r == nil || r.store == nil {
		return nil, errors.New("shadow: recorder store unavailable")
	}
	if limit <= 0 || limit > MaxDiffHistory {
		limit = MaxDiffHistory
	}
	out := make([]ShadowDiffRecord, 0)
	if strings.TrimSpace(unitID) == "" {
		return out, nil
	}
	actors, err := r.store.ListActors(ctx, StateActorType)
	if err != nil {
		return nil, fmt.Errorf("shadow: list actors: %w", err)
	}
	for _, actorID := range actors {
		actorUnit, actorShadow, ok := decodeShadowKey(actorID)
		if !ok || actorUnit != unitID {
			continue
		}
		if shadowJudge != "" && actorShadow != shadowJudge {
			continue
		}
		sm, err := r.store.StateManager(StateActorType, actorID)
		if err != nil {
			return nil, fmt.Errorf("shadow: open state manager: %w", err)
		}
		var summary ShadowSummary
		if getErr := sm.Get(ctx, StateKey, &summary); getErr != nil {
			if errors.Is(getErr, actorrt.ErrStateNotFound) {
				continue
			}
			return nil, fmt.Errorf("shadow: read summary: %w", getErr)
		}
		out = append(out, summary.Diffs...)
	}
	slices.SortStableFunc(out, func(a, b ShadowDiffRecord) int {
		switch {
		case a.ObservedAt.Before(b.ObservedAt):
			return -1
		case a.ObservedAt.After(b.ObservedAt):
			return 1
		default:
			return 0
		}
	})
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	if out == nil {
		out = make([]ShadowDiffRecord, 0)
	}
	return out, nil
}

func (r *Recorder) keySemaphore(key string) chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sems == nil {
		r.sems = make(map[string]chan struct{})
	}
	sem := r.sems[key]
	if sem == nil {
		sem = make(chan struct{}, 1)
		r.sems[key] = sem
	}
	return sem
}

func finalizeSummary(summary *ShadowSummary) {
	if summary.Diffs == nil {
		summary.Diffs = make([]ShadowDiffRecord, 0)
	}
	if summary.AgreedCount < 0 {
		summary.AgreedCount = 0
	}
	if summary.TotalCompared < 0 {
		summary.TotalCompared = 0
	}
	summary.DisagreedCount = summary.TotalCompared - summary.AgreedCount
	if summary.TotalCompared > 0 {
		summary.AgreementRate = float64(summary.AgreedCount) / float64(summary.TotalCompared)
		summary.AvgPrimaryLatencyMS = float64(summary.TotalPrimaryLatencyMS) / float64(summary.TotalCompared)
		summary.AvgShadowLatencyMS = float64(summary.TotalShadowLatencyMS) / float64(summary.TotalCompared)
	} else {
		summary.AgreementRate = 0
		summary.AvgPrimaryLatencyMS = 0
		summary.AvgShadowLatencyMS = 0
	}
}

func encodeShadowKey(unitID, shadowJudge string) string {
	unit := base64.RawURLEncoding.EncodeToString([]byte(unitID))
	judge := base64.RawURLEncoding.EncodeToString([]byte(shadowJudge))
	return strconv.Itoa(len(unit)) + ":" + unit + "." + judge
}

func decodeShadowKey(key string) (unitID, shadowJudge string, ok bool) {
	colon := strings.IndexByte(key, ':')
	if colon <= 0 {
		return "", "", false
	}
	length, err := strconv.Atoi(key[:colon])
	if err != nil || length <= 0 {
		return "", "", false
	}
	rest := key[colon+1:]
	if length >= len(rest) || rest[length] != '.' {
		return "", "", false
	}
	unitBytes, err := base64.RawURLEncoding.DecodeString(rest[:length])
	if err != nil {
		return "", "", false
	}
	judgeBytes, err := base64.RawURLEncoding.DecodeString(rest[length+1:])
	if err != nil {
		return "", "", false
	}
	return string(unitBytes), string(judgeBytes), true
}
