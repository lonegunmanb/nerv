package engine

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
)

// Errors returned by the observation and triage surface.
var (
	ErrInvalidTriageState  = errors.New("engine: invalid triage state")
	ErrActionRevoked       = errors.New("engine: action revoked")
	ErrActionNotFound      = errors.New("engine: action not found")
	ErrUnitNotFound        = errors.New("engine: unit not found")
	ErrUnitAlreadyArchived = errors.New("engine: unit already archived")
)

// SourceFileSnapshot is a bounded, read-only source view for a loaded unit.
type SourceFileSnapshot struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	LineCount int    `json:"line_count"`
	Content   string `json:"content"`
}

// TopologyNode and TopologyEdge are the stable wire representation of a unit graph.
type TopologyNode struct {
	Address                 string `json:"address"`
	Kind                    string `json:"kind"`
	Name                    string `json:"name,omitempty"`
	Col                     int    `json:"col"`
	InFlightCount           int    `json:"in_flight_count"`
	ActiveCooldownCount     int    `json:"active_cooldown_count"`
	TotalSuppressedCooldown uint64 `json:"total_suppressed_cooldown"`
}

type TopologyEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"edge_kind"`
}

type GateSlots struct {
	Filled       int      `json:"filled"`
	Total        int      `json:"total"`
	MissingSlots []string `json:"missing_slots,omitempty"`
	TriState     string   `json:"tri_state,omitempty"`
}

type TimeoutSnapshot struct {
	Phase       string    `json:"phase,omitempty"`
	RemainingMS int64     `json:"remaining_ms,omitempty"`
	NextFireAt  time.Time `json:"next_fire_at,omitzero"`
}

type ReflexSnapshot struct {
	Phase                   string    `json:"phase,omitempty"`
	Mode                    string    `json:"mode,omitempty"`
	OperationID             string    `json:"operation_id,omitempty"`
	RemoteRef               string    `json:"remote_ref,omitempty"`
	Attempt                 uint64    `json:"attempt,omitempty"`
	CooldownRemainingMS     int64     `json:"cooldown_remaining_ms,omitempty"`
	SuppressedCooldownCount uint64    `json:"suppressed_cooldown_count,omitempty"`
	LastSucceededAt         time.Time `json:"last_succeeded_at,omitzero"`
	Revoked                 bool      `json:"revoked"`
	UpdatedAt               time.Time `json:"updated_at,omitzero"`
}

type InstanceSnapshot struct {
	ResourceKey  string          `json:"resource_key"`
	UrgencyRank  int             `json:"urgency_rank"`
	GateSlots    GateSlots       `json:"gate_slots"`
	TimeoutState TimeoutSnapshot `json:"timeout_state"`
	ReflexState  ReflexSnapshot  `json:"reflex_state"`
}

type UnitSnapshot struct {
	UnitID      string               `json:"unit_id"`
	DirPath     string               `json:"dir_path,omitempty"`
	Status      store.UnitStatus     `json:"status,omitempty"`
	Nodes       []TopologyNode       `json:"nodes"`
	Edges       []TopologyEdge       `json:"edges"`
	Instances   []InstanceSnapshot   `json:"instances"`
	SourceFiles []SourceFileSnapshot `json:"source_files,omitzero"`
}

type TriageGuidance struct {
	TriggerSummary string   `json:"trigger_summary,omitempty"`
	BlockReason    string   `json:"block_reason,omitempty"`
	Checklist      []string `json:"checklist,omitempty"`
}

type ActionSnapshot struct {
	UnitID                  string         `json:"unit_id"`
	ReflexAddr              string         `json:"reflex_addr"`
	ResourceKey             string         `json:"resource_key"`
	OperationID             string         `json:"operation_id"`
	Phase                   string         `json:"phase,omitempty"`
	EffectiveStatus         string         `json:"effective_status"`
	Attempt                 uint64         `json:"attempt,omitempty"`
	RemoteRef               string         `json:"remote_ref,omitempty"`
	CooldownRemainingMS     int64          `json:"cooldown_remaining_ms,omitempty"`
	SuppressedCooldownCount uint64         `json:"suppressed_cooldown_count,omitempty"`
	Revoked                 bool           `json:"revoked"`
	UpdatedAt               time.Time      `json:"updated_at,omitzero"`
	TriageGuidance          TriageGuidance `json:"triage_guidance"`
}

type TriageRequest struct {
	UnitID       string `json:"unit_id"`
	ReflexAddr   string `json:"reflex_addr"`
	ResourceKey  string `json:"resource_key"`
	OperationID  string `json:"operation_id"`
	Decision     string `json:"decision"`
	Reason       string `json:"reason"`
	OperatorType string `json:"operator_type"`
	OperatorID   string `json:"operator_id"`
}

type TriageAuditRecord struct {
	OperationID  string    `json:"operation_id"`
	Decision     string    `json:"decision"`
	Reason       string    `json:"reason"`
	OperatorType string    `json:"operator_type"`
	OperatorID   string    `json:"operator_id"`
	DecidedAt    time.Time `json:"decided_at"`
}

type CooldownRecord struct {
	LastSucceededAt time.Time `json:"last_succeeded_at"`
	SuppressedCount uint64    `json:"suppressed_count"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// errObservePending keeps the test-author stubs fail closed.
var errObservePending = errors.New("engine: observation pending implementation")

func (*Engine) SnapshotUnit(context.Context, string) (UnitSnapshot, error) {
	return UnitSnapshot{}, errObservePending
}

func (*Engine) ListActionSnapshots(context.Context, []string) ([]ActionSnapshot, error) {
	return nil, errObservePending
}

func (*Engine) TriageAction(context.Context, TriageRequest) (ActionSnapshot, error) {
	return ActionSnapshot{}, errObservePending
}

func (*Engine) RevokeUnit(context.Context, string, string) error {
	return errObservePending
}
