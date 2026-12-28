// Package actorrt defines the persistence and delivery boundary of an actor.
package actorrt

import (
	"cmp"
	"errors"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const KeyActorEnvelope = "nerv:actor:envelope"
const DefaultAckReminderName = "nerv_outbox_ack_retry"

var (
	ErrStateNotFound         = errors.New("actorrt: state not found")
	ErrPreconditionFailed    = errors.New("actorrt: precondition failed")
	errPendingImplementation = errors.New("actorrt: pending implementation")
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

func CloneViaJSON[T any](in T) (T, error)            { var zero T; return zero, errPendingImplementation }
func CloneDomain[T any](in T) (T, error)             { var zero T; return zero, errPendingImplementation }
func SortedKeys[K cmp.Ordered, V any](m map[K]V) []K { return nil }

func SetHas[T cmp.Ordered](set []T, item T) bool { return false }
func SetAdd[T cmp.Ordered](set []T, item T) []T  { return nil }
func SetDel[T cmp.Ordered](set []T, item T) []T  { return nil }
func SetPeek[T cmp.Ordered](set []T) T           { var zero T; return zero }

func SeqHas[T comparable](seq []T, item T) bool    { return false }
func SeqHead[T comparable](seq []T) T              { var zero T; return zero }
func SeqTail[T comparable](seq []T) []T            { return nil }
func SeqAppend[T comparable](seq []T, item T) []T  { return nil }
func SeqPrepend[T comparable](item T, seq []T) []T { return nil }
func SeqRemove[T comparable](seq []T, item T) []T  { return nil }

func MapGet[K cmp.Ordered, V any](m map[K]V, key K) V                { var zero V; return zero }
func MapSet[K cmp.Ordered, V any](m map[K]V, key K, value V) map[K]V { return nil }
func MapDel[K cmp.Ordered, V any](m map[K]V, key K) map[K]V          { return nil }
