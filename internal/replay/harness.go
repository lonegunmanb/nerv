package replay

import (
	"context"
	"errors"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
)

var ErrMaxDrainStepsExceeded = errors.New("replay: max drain steps exceeded")

// UnitStatus is the lifecycle state of the ruleset under replay.
type UnitStatus string

const (
	UnitActive   UnitStatus = "ACTIVE"
	UnitResolved UnitStatus = "RESOLVED"
)

// ReplayConfig supplies a plan and offline dependencies.
type ReplayConfig struct {
	Plan          *lang.CompiledPlan
	Runner        spi.ActionRunner
	Blobs         spi.BlobStore
	AuthzEpoch    uint64
	StartAt       time.Time
	MaxDrainSteps int
}

// ReplayReport contains final state and the action audit trail.
type ReplayReport struct {
	PlanRevision    string                                           `json:"plan_revision"`
	UnitStatus      UnitStatus                                       `json:"unit_status"`
	RetireReason    string                                           `json:"retire_reason,omitempty"`
	EventsProcessed int                                              `json:"events_processed"`
	TicksProcessed  int                                              `json:"ticks_processed"`
	GateStates      map[string]map[string]gatedomain.GateState       `json:"gate_states"`
	TimeoutPhases   map[string]map[string]timeoutdomain.TimeoutPhase `json:"timeout_phases"`
	ReflexPhases    map[string]map[string]reflexdomain.ReflexPhase   `json:"reflex_phases"`
	Actions         []RecordedAction                                 `json:"actions"`
	Warnings        []string                                         `json:"warnings"`
}

// ReplayHarness runs a compiled plan against a logical stream.
type ReplayHarness struct{}

func NewReplayHarness(_ ReplayConfig) (*ReplayHarness, error) { return &ReplayHarness{}, nil }

func (*ReplayHarness) Run(context.Context, []StreamRecord) (ReplayReport, error) {
	return ReplayReport{}, errReplayPending
}
