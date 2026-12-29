package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// LatticeOp identifies a controlled join-semilattice merge operation.
type LatticeOp string

const (
	OpMaxTime          LatticeOp = "max_time"
	OpMinTime          LatticeOp = "min_time"
	OpMaxNumber        LatticeOp = "max"
	OpMinNumber        LatticeOp = "min"
	OpSetUnion         LatticeOp = "set_union"
	OpLatestByRevision LatticeOp = "latest_by_revision"
)

// SlotState is the deterministic accumulated value of a single gate merge slot.
type SlotState struct {
	Op            LatticeOp  `json:"op"`
	TimeVal       *time.Time `json:"time_val,omitempty"`
	NumVal        *float64   `json:"num_val,omitempty"`
	SetVal        []string   `json:"set_val"`
	HasRev        bool       `json:"has_rev"`
	Rev           uint64     `json:"rev"`
	ValueJSON     []byte     `json:"value_json"`
	PayloadDigest string     `json:"payload_digest,omitempty"`
	Conflict      bool       `json:"conflict"`
}

// Clone returns a deep copy of the slot state.
func (s SlotState) Clone() SlotState {
	out := SlotState{
		Op:            s.Op,
		HasRev:        s.HasRev,
		Rev:           s.Rev,
		PayloadDigest: s.PayloadDigest,
		Conflict:      s.Conflict,
	}
	if s.TimeVal != nil {
		value := *s.TimeVal
		out.TimeVal = &value
	}
	if s.NumVal != nil {
		value := *s.NumVal
		out.NumVal = &value
	}
	if s.SetVal != nil {
		out.SetVal = make([]string, len(s.SetVal))
		copy(out.SetVal, s.SetVal)
	}
	if s.ValueJSON != nil {
		out.ValueJSON = make([]byte, len(s.ValueJSON))
		copy(out.ValueJSON, s.ValueJSON)
	}
	return out
}

// SlotObservation is a single observed value for a gate merge slot.
type SlotObservation struct {
	Slot      string
	Op        LatticeOp
	TimeVal   *time.Time
	NumVal    *float64
	SetItems  []string
	Rev       uint64
	ValueJSON []byte
}

// MergeSlot applies one observation to a slot state using its controlled lattice operation.
func MergeSlot(cur SlotState, hasCur bool, obs SlotObservation) (SlotState, error) {
	if strings.TrimSpace(obs.Slot) == "" {
		return SlotState{}, errors.New("domain: slot must not be blank")
	}
	if !isValidLatticeOp(obs.Op) {
		return SlotState{}, fmt.Errorf("domain: unknown lattice op %q", obs.Op)
	}
	if hasCur && cur.Op != obs.Op {
		return SlotState{}, fmt.Errorf("domain: slot op mismatch: have %q, want %q", cur.Op, obs.Op)
	}
	switch obs.Op {
	case OpMaxTime, OpMinTime:
		return mergeTimeSlot(cur, hasCur, obs)
	case OpMaxNumber, OpMinNumber:
		return mergeNumberSlot(cur, hasCur, obs)
	case OpSetUnion:
		return mergeSetSlot(cur, hasCur, obs), nil
	case OpLatestByRevision:
		return mergeRevisionSlot(cur, hasCur, obs)
	default:
		return SlotState{}, fmt.Errorf("domain: unknown lattice op %q", obs.Op)
	}
}

func mergeTimeSlot(cur SlotState, hasCur bool, obs SlotObservation) (SlotState, error) {
	if obs.TimeVal == nil {
		if !hasCur {
			return SlotState{Op: obs.Op, SetVal: []string{}}, nil
		}
		return cur.Clone(), nil
	}
	if obs.TimeVal.IsZero() {
		return SlotState{}, errors.New("domain: time_val must not be zero")
	}
	candidate := obs.TimeVal.UTC()
	if !hasCur || cur.TimeVal == nil {
		out := initialSlotState(cur, hasCur, obs.Op)
		out.TimeVal = &candidate
		return out, nil
	}
	if obs.Op == OpMaxTime && cur.TimeVal.Before(candidate) {
		out := cur.Clone()
		out.TimeVal = &candidate
		return out, nil
	}
	if obs.Op == OpMinTime && candidate.Before(*cur.TimeVal) {
		out := cur.Clone()
		out.TimeVal = &candidate
		return out, nil
	}
	return cur.Clone(), nil
}

func mergeNumberSlot(cur SlotState, hasCur bool, obs SlotObservation) (SlotState, error) {
	if obs.NumVal == nil {
		if !hasCur {
			return SlotState{Op: obs.Op, SetVal: []string{}}, nil
		}
		return cur.Clone(), nil
	}
	candidate := *obs.NumVal
	if math.IsNaN(candidate) || math.IsInf(candidate, 0) {
		return SlotState{}, errors.New("domain: num_val must be finite")
	}
	if candidate == 0 {
		candidate = 0
	}
	if !hasCur || cur.NumVal == nil {
		out := initialSlotState(cur, hasCur, obs.Op)
		out.NumVal = &candidate
		return out, nil
	}
	if obs.Op == OpMaxNumber && candidate > *cur.NumVal {
		out := cur.Clone()
		out.NumVal = &candidate
		return out, nil
	}
	if obs.Op == OpMinNumber && candidate < *cur.NumVal {
		out := cur.Clone()
		out.NumVal = &candidate
		return out, nil
	}
	return cur.Clone(), nil
}

func mergeSetSlot(cur SlotState, hasCur bool, obs SlotObservation) SlotState {
	out := initialSlotState(cur, hasCur, obs.Op)
	merged := make([]string, 0, len(out.SetVal)+len(obs.SetItems))
	merged = append(merged, out.SetVal...)
	merged = append(merged, obs.SetItems...)
	slices.Sort(merged)
	merged = slices.Compact(merged)
	out.SetVal = merged
	return out
}

func mergeRevisionSlot(cur SlotState, hasCur bool, obs SlotObservation) (SlotState, error) {
	canon, digest, err := canonicalJSON(obs.ValueJSON)
	if err != nil {
		return SlotState{}, err
	}
	if !hasCur || !cur.HasRev || obs.Rev > cur.Rev {
		out := initialSlotState(cur, hasCur, obs.Op)
		out.HasRev = true
		out.Rev = obs.Rev
		out.ValueJSON = bytes.Clone(canon)
		out.PayloadDigest = digest
		out.Conflict = false
		return out, nil
	}
	if obs.Rev < cur.Rev {
		return cur.Clone(), nil
	}
	if cur.Conflict || cur.PayloadDigest != digest {
		out := cur.Clone()
		out.Conflict = true
		out.ValueJSON = nil
		out.PayloadDigest = ""
		return out, nil
	}
	return cur.Clone(), nil
}

func initialSlotState(cur SlotState, hasCur bool, op LatticeOp) SlotState {
	if hasCur {
		out := cur.Clone()
		out.Op = op
		return out
	}
	return SlotState{Op: op, SetVal: []string{}}
}

func canonicalJSON(raw []byte) ([]byte, string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, "", errors.New("domain: value_json must not be empty")
	}
	if !utf8.Valid(raw) {
		return nil, "", errors.New("domain: value_json must be valid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, "", fmt.Errorf("domain: decode value_json: %w", err)
	}
	var trailing struct{}
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, "", errors.New("domain: value_json must contain a single JSON value")
		}
		return nil, "", fmt.Errorf("domain: decode trailing value_json: %w", err)
	}
	canon, err := json.Marshal(value)
	if err != nil {
		return nil, "", fmt.Errorf("domain: encode canonical value_json: %w", err)
	}
	sum := sha256.Sum256(canon)
	return canon, hex.EncodeToString(sum[:]), nil
}

func isValidLatticeOp(op LatticeOp) bool {
	switch op {
	case OpMaxTime, OpMinTime, OpMaxNumber, OpMinNumber, OpSetUnion, OpLatestByRevision:
		return true
	default:
		return false
	}
}
