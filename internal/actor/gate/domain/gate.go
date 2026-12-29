package domain

import (
	"errors"
	"slices"
	"time"
)

// GateState is the pure value state of a gate actor.
type GateState struct {
	Slots      map[string]SlotState `json:"slots"`
	Pins       map[string]TriBool   `json:"pins"`
	Conflict   bool                 `json:"conflict"`
	ResolvedAt *time.Time           `json:"resolved_at,omitempty"`
}

// Clone returns a deep copy of the gate state.
func (s GateState) Clone() GateState {
	out := GateState{Conflict: s.Conflict}
	if s.Slots != nil {
		out.Slots = make(map[string]SlotState, len(s.Slots))
		for key, slot := range s.Slots {
			out.Slots[key] = slot.Clone()
		}
	}
	if s.Pins != nil {
		out.Pins = make(map[string]TriBool, len(s.Pins))
		for key, pin := range s.Pins {
			out.Pins[key] = pin
		}
	}
	if s.ResolvedAt != nil {
		value := *s.ResolvedAt
		out.ResolvedAt = &value
	}
	return out
}

// DerivedResult is the pure output of a gate derived evaluator.
type DerivedResult struct {
	Pins   map[string]TriBool
	GCWhen TriBool
}

// DerivedFunc computes derived pins and the GC closure condition from merged slots.
type DerivedFunc func(slots map[string]SlotState) DerivedResult

// ApplyResult reports pin edges and conflict status produced by one reduction step.
type ApplyResult struct {
	Rising   []string `json:"rising"`
	Falling  []string `json:"falling"`
	Changed  []string `json:"changed"`
	Conflict bool     `json:"conflict"`
}

// ApplyObservations reduces a batch of observations into a new gate state and edge result.
func ApplyObservations(cur GateState, obsList []SlotObservation, eval DerivedFunc, logicalNow time.Time) (GateState, ApplyResult, error) {
	if eval == nil {
		return GateState{}, ApplyResult{}, errors.New("domain: derived evaluator must not be nil")
	}
	if logicalNow.IsZero() {
		return GateState{}, ApplyResult{}, errors.New("domain: logical_now must not be zero")
	}
	next := cur.Clone()
	if next.Slots == nil {
		next.Slots = make(map[string]SlotState)
	}
	for _, obs := range obsList {
		existing, hasCur := next.Slots[obs.Slot]
		merged, err := MergeSlot(existing, hasCur, obs)
		if err != nil {
			return GateState{}, ApplyResult{}, err
		}
		next.Slots[obs.Slot] = merged
	}
	next.Conflict = anySlotConflict(next.Slots)
	derived := eval(cloneSlotsForEval(next.Slots))
	next.Pins = clonePins(derived.Pins)
	if next.Conflict {
		for key := range next.Pins {
			next.Pins[key] = TriUnknown
		}
	}
	result := buildApplyResult(cur.Pins, next.Pins, next.Conflict)
	if derived.GCWhen == TriTrue && !next.Conflict {
		if next.ResolvedAt == nil {
			resolvedAt := logicalNow.UTC()
			next.ResolvedAt = &resolvedAt
		}
	} else {
		next.ResolvedAt = nil
	}
	return next, result, nil
}

// CanGC reports whether a resolved, conflict-free gate state may be garbage-collected.
func CanGC(state GateState, logicalNow time.Time, idleFor time.Duration) bool {
	if logicalNow.IsZero() || state.Conflict || state.ResolvedAt == nil || idleFor <= 0 {
		return false
	}
	return logicalNow.Sub(*state.ResolvedAt) >= idleFor
}

func anySlotConflict(slots map[string]SlotState) bool {
	conflict := false
	for _, slot := range slots {
		conflict = conflict || slot.Conflict
	}
	return conflict
}

func cloneSlotsForEval(slots map[string]SlotState) map[string]SlotState {
	out := make(map[string]SlotState, len(slots))
	for key, slot := range slots {
		out[key] = slot.Clone()
	}
	return out
}

func clonePins(pins map[string]TriBool) map[string]TriBool {
	out := make(map[string]TriBool, len(pins))
	for key, pin := range pins {
		out[key] = pin
	}
	return out
}

func buildApplyResult(prevPins, nextPins map[string]TriBool, conflict bool) ApplyResult {
	result := ApplyResult{
		Rising:   []string{},
		Falling:  []string{},
		Changed:  []string{},
		Conflict: conflict,
	}
	keys := make(map[string]struct{}, len(prevPins)+len(nextPins))
	for key := range prevPins {
		keys[key] = struct{}{}
	}
	for key := range nextPins {
		keys[key] = struct{}{}
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	slices.Sort(ordered)
	for _, key := range ordered {
		prev := prevPins[key]
		now := nextPins[key]
		if prev != TriTrue && now == TriTrue {
			result.Rising = append(result.Rising, key)
		}
		if prev == TriTrue && now != TriTrue {
			result.Falling = append(result.Falling, key)
		}
		if prev != now {
			result.Changed = append(result.Changed, key)
		}
	}
	return result
}
