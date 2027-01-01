package thalamus

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/store"
)

type RouteRule struct {
	UnitID      string
	DirPath     string
	SignalType  string
	ResourceKey string
	Keyword     string
	Status      store.UnitStatus
}

type RouteResult struct {
	ActiveUnitIDs      []string
	WakeDormantUnitIDs []string
	Matched            bool
}

type exactKey struct {
	SignalType  string
	ResourceKey string
}

type HybridRouter struct {
	mu     sync.RWMutex
	byUnit map[string][]RouteRule
	exact  map[exactKey]map[string][]RouteRule
	wild   map[string]map[string][]RouteRule
}

type routeMatchState struct {
	payloadLower string
	payloadReady bool
}

func NewHybridRouter() *HybridRouter {
	return &HybridRouter{
		byUnit: make(map[string][]RouteRule),
		exact:  make(map[exactKey]map[string][]RouteRule),
		wild:   make(map[string]map[string][]RouteRule),
	}
}

func (r *HybridRouter) RegisterUnit(unitID string, status store.UnitStatus, rules []RouteRule) error {
	if trimBlank(unitID) {
		return fmt.Errorf("%w: thalamus: unit ID must not be blank", store.ErrInvalidArgument)
	}
	if status != store.UnitStatusActive && status != store.UnitStatusDormant {
		return fmt.Errorf("%w: thalamus: unsupported route status %q", store.ErrInvalidArgument, status)
	}
	normalized, err := normalizeRouteRules(unitID, status, rules)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitializedLocked()
	r.removeUnitLocked(unitID)
	r.addUnitLocked(unitID, normalized)
	return nil
}

func normalizeRouteRules(unitID string, status store.UnitStatus, rules []RouteRule) ([]RouteRule, error) {
	normalized := make([]RouteRule, len(rules))
	for i, rule := range rules {
		if trimBlank(rule.SignalType) {
			return nil, fmt.Errorf("%w: thalamus: route rule signal type must not be blank", store.ErrInvalidArgument)
		}
		rule.UnitID = unitID
		rule.Status = status
		rule.Keyword = strings.ToLower(rule.Keyword)
		normalized[i] = rule
	}
	return normalized, nil
}

func (r *HybridRouter) addUnitLocked(unitID string, rules []RouteRule) {
	r.byUnit[unitID] = rules
	for _, rule := range rules {
		if rule.ResourceKey == "" {
			bucket := r.wild[rule.SignalType]
			if bucket == nil {
				bucket = make(map[string][]RouteRule)
				r.wild[rule.SignalType] = bucket
			}
			bucket[unitID] = append(bucket[unitID], rule)
			continue
		}
		key := exactKey{SignalType: rule.SignalType, ResourceKey: rule.ResourceKey}
		bucket := r.exact[key]
		if bucket == nil {
			bucket = make(map[string][]RouteRule)
			r.exact[key] = bucket
		}
		bucket[unitID] = append(bucket[unitID], rule)
	}
}

func (r *HybridRouter) SetUnitStatus(unitID string, status store.UnitStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch status {
	case store.UnitStatusArchived, store.UnitStatusResolved:
		r.removeUnitLocked(unitID)
		return
	case store.UnitStatusActive, store.UnitStatusDormant:
	default:
		return
	}
	rules, ok := r.byUnit[unitID]
	if !ok {
		return
	}
	for i := range rules {
		rules[i].Status = status
	}
	for _, rule := range rules {
		r.updateBucketStatusLocked(unitID, rule, status)
	}
}

func (r *HybridRouter) updateBucketStatusLocked(unitID string, rule RouteRule, status store.UnitStatus) {
	var unitRules []RouteRule
	if rule.ResourceKey == "" {
		unitRules = r.wild[rule.SignalType][unitID]
	} else {
		key := exactKey{SignalType: rule.SignalType, ResourceKey: rule.ResourceKey}
		unitRules = r.exact[key][unitID]
	}
	for i := range unitRules {
		unitRules[i].Status = status
	}
}

func (r *HybridRouter) UnregisterUnit(unitID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeUnitLocked(unitID)
}

func (r *HybridRouter) removeUnitLocked(unitID string) {
	rules, ok := r.byUnit[unitID]
	if !ok {
		return
	}
	delete(r.byUnit, unitID)
	for _, rule := range rules {
		if rule.ResourceKey == "" {
			bucket := r.wild[rule.SignalType]
			if bucket == nil {
				continue
			}
			delete(bucket, unitID)
			if len(bucket) == 0 {
				delete(r.wild, rule.SignalType)
			}
			continue
		}
		key := exactKey{SignalType: rule.SignalType, ResourceKey: rule.ResourceKey}
		bucket := r.exact[key]
		if bucket == nil {
			continue
		}
		delete(bucket, unitID)
		if len(bucket) == 0 {
			delete(r.exact, key)
		}
	}
}

func (r *HybridRouter) ensureInitializedLocked() {
	if r.byUnit == nil {
		r.byUnit = make(map[string][]RouteRule)
	}
	if r.exact == nil {
		r.exact = make(map[exactKey]map[string][]RouteRule)
	}
	if r.wild == nil {
		r.wild = make(map[string]map[string][]RouteRule)
	}
}

func (r *HybridRouter) Route(ev protocol.EventEnvelope) RouteResult {
	active := make([]string, 0)
	dormant := make([]string, 0)
	r.mu.RLock()
	exactBucket := r.exact[exactKey{SignalType: ev.SignalType, ResourceKey: ev.ResourceKey}]
	wildBucket := r.wild[ev.SignalType]
	state := routeMatchState{}
	collectRouteMatches(exactBucket, ev.Payload, &state, &active, &dormant)
	collectRouteMatches(wildBucket, ev.Payload, &state, &active, &dormant)
	r.mu.RUnlock()

	active = sortedUnique(active)
	dormant = sortedUnique(dormant)
	return RouteResult{
		ActiveUnitIDs:      active,
		WakeDormantUnitIDs: dormant,
		Matched:            len(active) > 0 || len(dormant) > 0,
	}
}

func collectRouteMatches(
	bucket map[string][]RouteRule,
	payload []byte,
	state *routeMatchState,
	active, dormant *[]string,
) {
	for unitID, rules := range bucket {
		rule, matched := firstMatchingRule(rules, payload, state)
		if !matched {
			continue
		}
		switch rule.Status {
		case store.UnitStatusActive:
			*active = append(*active, unitID)
		case store.UnitStatusDormant:
			*dormant = append(*dormant, unitID)
		}
	}
}

func firstMatchingRule(rules []RouteRule, payload []byte, state *routeMatchState) (RouteRule, bool) {
	for _, rule := range rules {
		if state.matches(payload, rule.Keyword) {
			return rule, true
		}
	}
	return RouteRule{}, false
}

func (s *routeMatchState) matches(payload []byte, keyword string) bool {
	if keyword == "" {
		return true
	}
	if len(payload) == 0 {
		return false
	}
	if !s.payloadReady {
		s.payloadLower = strings.ToLower(string(payload))
		s.payloadReady = true
	}
	return strings.Contains(s.payloadLower, keyword)
}

func sortedUnique(ids []string) []string {
	if len(ids) < 2 {
		return ids
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func (r *HybridRouter) RouteAndSample(
	ctx context.Context,
	ev protocol.EventEnvelope,
	reservoir *blindspot.Reservoir,
) (RouteResult, bool, error) {
	result := r.Route(ev)
	if result.Matched || reservoir == nil {
		return result, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sample := blindspot.BlindspotSample{
		SignalID:       ev.EventID,
		SignalType:     ev.SignalType,
		SignalName:     ev.SignalName,
		ResourceKey:    ev.ResourceKey,
		ObservedAt:     ev.ObservedAt,
		PayloadExcerpt: string(ev.Payload),
	}
	retained, err := reservoir.ObserveUnmatched(ctx, "global", sample)
	if err != nil {
		return result, retained, err
	}
	return result, retained, nil
}
