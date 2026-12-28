// Package actorrt defines the persistence and delivery boundary of an actor.
package actorrt

import (
	"cmp"
	"encoding/json"
	"errors"
	"slices"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const KeyActorEnvelope = "nerv:actor:envelope"
const DefaultAckReminderName = "nerv_outbox_ack_retry"

var (
	ErrStateNotFound      = errors.New("actorrt: state not found")
	ErrPreconditionFailed = errors.New("actorrt: precondition failed")
)

type PersistedEnvelope[TCtrl, TDom any] struct {
	Control       TCtrl                     `json:"control"`
	Domain        TDom                      `json:"domain"`
	Outbox        []protocol.OutboxEnvelope `json:"outbox"`
	NextOutboxSeq uint64                    `json:"next_outbox_seq"`
}

type TransitionTrace struct {
	ActorType string `json:"actor_type"`
	ActorID   string `json:"actor_id"`
	Action    string `json:"action"`
	Seq       uint64 `json:"seq"`
	Control   any    `json:"control"`
	Domain    any    `json:"domain"`
	OutboxLen int    `json:"outbox_len"`
}

type Cloner[T any] interface{ Clone() T }

func CloneViaJSON[T any](in T) (T, error) {
	var out T
	raw, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, err
	}
	return out, nil
}

func CloneDomain[T any](in T) (T, error) {
	if cloner, ok := any(in).(Cloner[T]); ok {
		return cloner.Clone(), nil
	}
	return CloneViaJSON(in)
}

func SortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func SetHas[T cmp.Ordered](set []T, item T) bool { return slices.Contains(set, item) }

func SetAdd[T cmp.Ordered](set []T, item T) []T {
	out := make([]T, 0, len(set)+1)
	out = append(out, set...)
	out = append(out, item)
	slices.Sort(out)
	return slices.Compact(out)
}

func SetDel[T cmp.Ordered](set []T, item T) []T {
	out := make([]T, 0, len(set))
	for _, value := range set {
		if value != item {
			out = append(out, value)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func SetPeek[T cmp.Ordered](set []T) T {
	if len(set) == 0 {
		var zero T
		return zero
	}
	return slices.Min(set)
}

func SeqHas[T comparable](seq []T, item T) bool { return slices.Contains(seq, item) }

func SeqHead[T comparable](seq []T) T {
	if len(seq) == 0 {
		var zero T
		return zero
	}
	return seq[0]
}

func SeqTail[T comparable](seq []T) []T {
	if len(seq) <= 1 {
		return nil
	}
	out := make([]T, len(seq)-1)
	copy(out, seq[1:])
	return out
}

func SeqAppend[T comparable](seq []T, item T) []T {
	return append(seq[:len(seq):len(seq)], item)
}

func SeqPrepend[T comparable](item T, seq []T) []T {
	out := make([]T, len(seq)+1)
	out[0] = item
	copy(out[1:], seq)
	return out
}

func SeqRemove[T comparable](seq []T, item T) []T {
	index := slices.Index(seq, item)
	if index < 0 {
		out := make([]T, len(seq))
		copy(out, seq)
		return out
	}
	out := make([]T, 0, len(seq)-1)
	out = append(out, seq[:index]...)
	out = append(out, seq[index+1:]...)
	return out
}

func MapGet[K cmp.Ordered, V any](m map[K]V, key K) V { return m[key] }

func MapSet[K cmp.Ordered, V any](m map[K]V, key K, value V) map[K]V {
	out := make(map[K]V, len(m)+1)
	for existingKey, existingValue := range m {
		out[existingKey] = existingValue
	}
	out[key] = value
	return out
}

func MapDel[K cmp.Ordered, V any](m map[K]V, key K) map[K]V {
	out := make(map[K]V, len(m))
	for existingKey, existingValue := range m {
		out[existingKey] = existingValue
	}
	delete(out, key)
	return out
}
