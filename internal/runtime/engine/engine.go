// Package engine defines the database independent runtime orchestration API.
package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	neurongen "github.com/lonegunmanb/nerv/internal/actor/gen/neuron"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

var (
	ErrUnitArchived          = errors.New("engine: unit archived")
	ErrEngineAlreadyRunning  = errors.New("engine: already running")
	ErrMaxDrainStepsExceeded = errors.New("engine: max drain steps exceeded")
	ErrReservedTaskSignal    = errors.New("engine: reserved task signal type")
	errCollectorAborted      = errors.New("engine: collector admission aborted")
	errUnitCutoverPending    = errors.New("engine: unit cutover cleanup pending")
)

const (
	defaultReminderPollInterval = 500 * time.Millisecond
	defaultMaxDrainSteps        = 10000
	detachOperationTimeout      = 10 * time.Second
	maxExpectedSnapshotEntries  = 4096
	engineWakeActorType         = "engine"
	engineWakeActorID           = "wake"
	keyReflexCooldown           = "nerv:reflex:cooldown"
	unitIncarnationActorType    = "unit_incarnation"
	keyUnitIncarnation          = "incarnation"
	collectorIDHashLen          = 12
)

type unitRuntimeMarker struct {
	Incarnation        uint64 `json:"incarnation"`
	AppliedRevision    string `json:"applied_revision,omitempty"`
	PendingTarget      string `json:"pending_target,omitempty"`
	PendingIncarnation uint64 `json:"pending_incarnation,omitempty"`
	PendingCleanup     bool   `json:"pending_cleanup,omitempty"`
}

type reflexCooldownRecord struct {
	LastSucceededAt time.Time
	Deadline        time.Time
	CooldownNS      int64
	SuppressedCount uint64
	UpdatedAt       time.Time
}

// OperationBinder restores an action runner's routing for an operation after restart.
type OperationBinder interface {
	BindOperation(operationID, provider, actionType string) error
}

type EngineConfig struct {
	Store                store.Store
	Blobs                spi.BlobStore
	Collectors           spi.CollectorHost
	Runner               spi.ActionRunner
	Tasks                spi.TaskRunner
	ReminderPollInterval time.Duration
	MaxDrainSteps        int
	Now                  func() time.Time
	OnUnitRetired        func(ctx context.Context, unitID, reason string) error
	JudgePool            *judgepool.Pool
	EgressPolicy         policy.EgressPolicy
	JudgeResolver        func(unitID, judgeAddr, provider, judgeType string) (JudgeBinding, bool)
	Router               *thalamus.HybridRouter
	Blindspot            *blindspot.Reservoir
}

type Engine struct {
	cfg       EngineConfig
	now       func() time.Time
	scheduler *PersistentReminderScheduler
	pub       *routingPublisher
	bus       *relay.InMemoryBus
	barrier   *inflightBarrier

	mu         sync.Mutex
	units      map[string]*loadedUnit
	running    bool
	pollCancel context.CancelFunc
	pollWG     sync.WaitGroup
	bg         backgroundTasks

	actorsMu      sync.Mutex
	gateActors    map[string]*gategen.GateActor
	timeoutActors map[string]*timeoutgen.TimeoutActor
	reflexActors  map[string]*reflexgen.ReflexActor
	neuronActors  map[string]*neurongen.NeuronActor

	neuronMu              sync.Mutex
	pendingNeuronTriggers map[string]neuronTrigger
	neuronConfigs         map[string]map[string]lang.PlanNeuronNode

	passiveWakeMu     sync.Mutex
	passiveWakeErrors map[string]error

	triggerMu           sync.Mutex
	pendingGateTriggers map[string]gateTrigger

	expectedMu        sync.Mutex
	expectedSnapshots map[expectedSnapshotKey]map[string]map[string]replay.GateSnapshot

	internalMu     sync.Mutex
	internalEvents []engineInternalEvent
	internalHook   func(engineInternalEvent)

	judgeMu            sync.Mutex
	judgeSeqs          map[string]uint64
	judgeCommittedSeqs map[judgeStateKey]uint64
	judgeOrderLocks    map[judgeStateKey]chan struct{}
	judgeWriteLocks    map[judgeStateKey]chan struct{}
	judgeWriteBlocked  func(judgeStateKey)
	judgeCtx           context.Context
	judgeCancel        context.CancelFunc
	judgeGate          *judgeTaskGate

	taskMu            sync.Mutex
	taskCtx           context.Context
	taskCancel        context.CancelFunc
	taskGate          *judgeTaskGate
	taskWriteLocks    map[string]*taskWriteCoordinator
	taskWriteWaitHook func(string)

	drainSem chan struct{}

	cutoverMu     sync.Mutex
	cutoverSems   map[string]chan struct{}
	lifecycleMu   sync.Mutex
	lifecycle     map[string]chan struct{}
	eventGateMu   sync.Mutex
	eventGates    map[string]*unitEventGate
	eventWaitHook func(unitID string)
	admissionMu   sync.Mutex
	pendingAdm    map[string]*collectorAdmission

	outboxPublishHook func(context.Context, protocol.OutboxEnvelope) error
	ackOutboxHook     func(context.Context, string, string, relay.AckOutboxRequest) error
	drainInternalHook func(engineInternalEvent)

	nextWakeSeq atomic.Uint64
}

type loadedUnit struct {
	unitID         string
	sourcePath     string
	plan           *lang.CompiledPlan
	eval           *replay.ExprEvaluator
	record         store.UnitRecord
	fenced         atomic.Bool
	lifecycleState atomic.Pointer[store.UnitStatus]

	gateByAddr     map[string]lang.PlanGateNode
	timeoutByAddr  map[string]lang.PlanTimeoutNode
	neuronByAddr   map[string]lang.PlanNeuronNode
	reflexByAddr   map[string]lang.PlanExternalNode
	reflexByRising map[string][]lang.PlanExternalNode
	reflexByTimer  map[string][]lang.PlanExternalNode
	taskByRising   map[string][]lang.PlanExternalNode
	timeoutGate    map[string]string
	collectorIDs   []string
	collectorBySig map[string]string
	collectorGuar  map[string]spi.DeliveryGuarantee
	incarnation    uint64
	admitted       atomic.Bool
	taskGeneration atomic.Uint64

	snapshotsMu   sync.RWMutex
	gateSnapshots map[string]map[string]replay.GateSnapshot
}

type gateTrigger struct {
	rising       []string
	eventMap     map[string]any
	eventID      string
	selfResult   map[string]any
	judgeAnswers map[string]any
	taskResults  map[string]map[string]any
}

type engineInternalEvent struct {
	unitID            string
	unit              *loadedUnit
	ev                protocol.EventEnvelope
	selfEvent         map[string]any
	selfResult        map[string]any
	judgeAnswers      map[string]any
	judgeKey          judgeStateKey
	judgeSeq          uint64
	judgeEpoch        uint64
	isJudge           bool
	taskResults       map[string]map[string]any
	taskEpoch         uint64
	taskGeneration    uint64
	expectedSnapshots map[string]map[string]replay.GateSnapshot
	isTask            bool
}

type outboxKey struct {
	actorType string
	actorID   string
	seq       uint64
}

type expectedSnapshotKey struct {
	downstreamID string
	operationID  string
}

type routingPublisher struct {
	engine    *Engine
	mu        sync.Mutex
	deferred  []protocol.OutboxEnvelope
	published map[outboxKey]struct{}
}

var _ protocol.Publisher = (*routingPublisher)(nil)

type engineInvoker struct {
	engine *Engine
}

var _ relay.ActorInvoker = (*engineInvoker)(nil)

type inflightBarrier struct {
	mu      sync.Mutex
	n       int
	waiters []chan struct{}
}

type unitEventGate struct {
	mu      sync.Mutex
	readers int
	writer  bool
	changed chan struct{}
	onWait  func()
}

func newUnitEventGate(onWait func()) *unitEventGate {
	return &unitEventGate{changed: make(chan struct{}), onWait: onWait}
}

func (g *unitEventGate) acquire(ctx context.Context, exclusive bool) (func(), error) {
	for {
		g.mu.Lock()
		if !exclusive && !g.writer {
			g.readers++
			g.mu.Unlock()
			return g.releaseShared, nil
		}
		if exclusive && !g.writer && g.readers == 0 {
			g.writer = true
			g.mu.Unlock()
			return g.releaseExclusive, nil
		}
		changed := g.changed
		g.mu.Unlock()
		if g.onWait != nil {
			g.onWait()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (g *unitEventGate) releaseShared() {
	g.mu.Lock()
	if g.readers > 0 {
		g.readers--
	}
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *unitEventGate) releaseExclusive() {
	g.mu.Lock()
	g.writer = false
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *unitEventGate) notifyLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

type collectorAdmission struct {
	unit      *loadedUnit
	engine    *Engine
	published chan struct{}
	aborted   chan struct{}
	once      sync.Once
}

func newCollectorAdmission(engine *Engine, unit *loadedUnit) *collectorAdmission {
	return &collectorAdmission{
		unit:      unit,
		engine:    engine,
		published: make(chan struct{}),
		aborted:   make(chan struct{}),
	}
}

func (a *collectorAdmission) publish() {
	a.once.Do(func() { close(a.published) })
}

func (a *collectorAdmission) abort() {
	a.once.Do(func() { close(a.aborted) })
}

func (a *collectorAdmission) wait(ctx context.Context) error {
	if a == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-a.published:
		return nil
	case <-a.aborted:
		return errCollectorAborted
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) eventGateFor(unitID string) *unitEventGate {
	e.eventGateMu.Lock()
	defer e.eventGateMu.Unlock()
	if e.eventGates == nil {
		e.eventGates = make(map[string]*unitEventGate)
	}
	gate := e.eventGates[unitID]
	if gate == nil {
		gate = newUnitEventGate(func() {
			e.eventGateMu.Lock()
			hook := e.eventWaitHook
			e.eventGateMu.Unlock()
			if hook != nil {
				hook(unitID)
			}
		})
		e.eventGates[unitID] = gate
	}
	return gate
}

func (e *Engine) acquireUnitEvent(ctx context.Context, unitID string, exclusive bool) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.eventGateFor(unitID).acquire(ctx, exclusive)
}

func (e *Engine) lifecycleFor(unitID string) chan struct{} {
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()
	if e.lifecycle == nil {
		e.lifecycle = make(map[string]chan struct{})
	}
	sem := e.lifecycle[unitID]
	if sem == nil {
		sem = make(chan struct{}, 1)
		e.lifecycle[unitID] = sem
	}
	return sem
}

func (e *Engine) acquireUnitLifecycle(ctx context.Context, unitID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sem := e.lifecycleFor(unitID)
	select {
	case sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-sem
			return nil, err
		}
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Engine) setPendingAdmission(unitID string, admission *collectorAdmission) {
	e.admissionMu.Lock()
	if e.pendingAdm == nil {
		e.pendingAdm = make(map[string]*collectorAdmission)
	}
	e.pendingAdm[unitID] = admission
	e.admissionMu.Unlock()
}

func (e *Engine) clearPendingAdmission(unitID string, admission *collectorAdmission) {
	e.admissionMu.Lock()
	if current := e.pendingAdm[unitID]; admission == nil || current == admission {
		delete(e.pendingAdm, unitID)
	}
	e.admissionMu.Unlock()
}

func (e *Engine) readUnitMarker(ctx context.Context, unitID string) (unitRuntimeMarker, error) {
	sm, err := e.cfg.Store.StateManager(unitIncarnationActorType, unitID)
	if err != nil {
		return unitRuntimeMarker{}, err
	}
	var marker unitRuntimeMarker
	if err := sm.Get(ctx, keyUnitIncarnation, &marker); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return unitRuntimeMarker{}, nil
		}
		return unitRuntimeMarker{}, err
	}
	return marker, nil
}

func (e *Engine) writeUnitMarker(ctx context.Context, unitID string, marker unitRuntimeMarker) error {
	sm, err := e.cfg.Store.StateManager(unitIncarnationActorType, unitID)
	if err != nil {
		return err
	}
	if marker == (unitRuntimeMarker{}) {
		if err := sm.Remove(ctx, keyUnitIncarnation); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
			return err
		}
	} else if err := sm.Set(ctx, keyUnitIncarnation, marker); err != nil {
		return err
	}
	return sm.Save(ctx)
}

// UnitCollectorID returns the legacy collector identifier used by the first
// incarnation of a unit. Event-stream checkpoints persist under this ID.
func UnitCollectorID(unitID, address string) string {
	return unitID + ":" + address
}

// CutoverCollectorID returns a revision-scoped collector identifier for a
// replacement incarnation. It isolates provider config staging and forces
// snapshot pollers to bootstrap a fresh cursor.
func CutoverCollectorID(unitID, address, planRevision string) string {
	sum := sha256.Sum256([]byte(planRevision))
	suffix := hex.EncodeToString(sum[:])[:collectorIDHashLen]
	return unitID + ":" + address + "#" + suffix
}

func collectorGuarantee(signalType string) spi.DeliveryGuarantee {
	if isSnapshotSignal(signalType) {
		return spi.DeliveryStateSnapshot
	}
	return spi.DeliveryEvent
}

func isSnapshotSignal(signalType string) bool {
	lower := strings.ToLower(signalType)
	return strings.HasSuffix(lower, "_state") || strings.HasSuffix(lower, "_snapshot") ||
		strings.HasSuffix(lower, "_rollup") || strings.HasSuffix(lower, "_review")
}

// PendingCutover reports whether loading planRevision for unitID will perform a
// cutover transition instead of a first-time load.
func (e *Engine) PendingCutover(ctx context.Context, unitID, planRevision string) (bool, error) {
	marker, err := e.readUnitMarker(ctx, unitID)
	if err != nil {
		return false, err
	}
	if marker.PendingTarget != "" && marker.PendingTarget == planRevision {
		return marker.PendingCleanup, nil
	}
	if marker.AppliedRevision != "" && marker.AppliedRevision != planRevision {
		return true, nil
	}
	return false, nil
}

// encodeActorIDWithInc encodes an actor ID tagged with a unit incarnation.
// Incarnation zero preserves the historical untagged encoding.
func encodeActorIDWithInc(unitID, addr, key string, incarnation uint64) string {
	base := encodeActorID(unitID, addr, key)
	if incarnation == 0 {
		return base
	}
	sep := strings.IndexByte(base, '|')
	if sep < 0 {
		return base
	}
	return base[:sep+1] + fmt.Sprintf("v%d|", incarnation) + base[sep+1:]
}

func decodeActorIDWithInc(actorID string) (unitID, addr, key string, incarnation uint64, ok bool) {
	unitID, addr, key, ok = decodeActorID(actorID)
	if !ok {
		return "", "", "", 0, false
	}
	rest := actorID
	first := strings.IndexByte(rest, '|')
	if first < 0 {
		return unitID, addr, key, 0, true
	}
	after := rest[first+1:]
	if strings.HasPrefix(after, "v") {
		next := strings.IndexByte(after, '|')
		if next > 1 {
			if parsed, err := strconv.ParseUint(after[1:next], 10, 64); err == nil {
				incarnation = parsed
			}
		}
	}
	return unitID, addr, key, incarnation, true
}

func actorIDIncarnation(actorID string) uint64 {
	_, _, _, inc, ok := decodeActorIDWithInc(actorID)
	if !ok {
		return 0
	}
	return inc
}

func (u *loadedUnit) actorID(addr, key string) string {
	return encodeActorIDWithInc(u.unitID, addr, key, u.incarnation)
}

type epochFencedRunner struct {
	engine *Engine
	unitID string
	next   spi.ActionRunner
}

var _ spi.ActionRunner = (*epochFencedRunner)(nil)
var _ OperationBinder = (*epochFencedRunner)(nil)

func (r *epochFencedRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	unit := r.engine.getUnit(r.unitID)
	if unit == nil || unit.fenced.Load() {
		return staleEpochReceipt(req), nil
	}
	active := r.engine.currentUnitAuthzEpoch(r.unitID, 1)
	if req.Causal.AuthzEpoch < active {
		return staleEpochReceipt(req), nil
	}
	return r.next.Execute(ctx, req)
}

func staleEpochReceipt(req spi.ActionRequest) spi.ActionReceipt {
	return spi.ActionReceipt{
		OperationID:  req.Causal.OperationID,
		Status:       spi.ActionStatusConflict,
		ErrorMessage: protocol.ErrStaleEpoch.Error(),
	}
}

func (r *epochFencedRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	return r.next.Reconcile(ctx, operationID, remoteRef)
}

func (r *epochFencedRunner) BindOperation(operationID, provider, actionType string) error {
	if binder, ok := r.next.(OperationBinder); ok {
		return binder.BindOperation(operationID, provider, actionType)
	}
	return nil
}

func (r *epochFencedRunner) Kind() string {
	if k, ok := r.next.(interface{ Kind() string }); ok {
		return k.Kind()
	}
	return "epoch_fenced"
}

type backgroundTasks struct {
	mu       sync.Mutex
	closed   bool
	waiters  int
	waitDone chan struct{}
	wg       sync.WaitGroup
}

func (b *backgroundTasks) admit() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	b.wg.Add(1)
	return true
}

func (b *backgroundTasks) done() {
	b.wg.Done()
}

func (b *backgroundTasks) closeAndWait() {
	b.mu.Lock()
	b.closed = true
	b.waiters++
	b.mu.Unlock()
	b.wg.Wait()
	b.mu.Lock()
	b.waiters--
	if b.waiters == 0 && b.waitDone != nil {
		close(b.waitDone)
		b.waitDone = nil
	}
	b.mu.Unlock()
}

func (b *backgroundTasks) reopen() {
	for {
		b.mu.Lock()
		if b.waiters == 0 {
			b.closed = false
			b.mu.Unlock()
			return
		}
		ch := b.waitDone
		if ch == nil {
			ch = make(chan struct{})
			b.waitDone = ch
		}
		b.mu.Unlock()
		<-ch
	}
}

type judgeTaskGate struct {
	mu      sync.Mutex
	closed  bool
	n       int
	waiters []chan struct{}
	errs    []error
}

func newJudgeTaskGate() *judgeTaskGate {
	return &judgeTaskGate{}
}

func (g *judgeTaskGate) admit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.n++
	return true
}

func (g *judgeTaskGate) done() {
	g.mu.Lock()
	if g.n > 0 {
		g.n--
	}
	if g.n == 0 {
		for _, ch := range g.waiters {
			close(ch)
		}
		g.waiters = nil
	}
	g.mu.Unlock()
}

func (g *judgeTaskGate) fail(err error) {
	if err == nil {
		return
	}
	g.mu.Lock()
	g.errs = append(g.errs, err)
	g.mu.Unlock()
}

func (g *judgeTaskGate) isClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

func (g *judgeTaskGate) close() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *judgeTaskGate) reopen() {
	g.mu.Lock()
	g.closed = false
	g.mu.Unlock()
}

func (g *judgeTaskGate) wait(ctx context.Context) error {
	for {
		g.mu.Lock()
		if g.n == 0 {
			err := errors.Join(g.errs...)
			g.errs = nil
			g.mu.Unlock()
			return err
		}
		ch := make(chan struct{})
		g.waiters = append(g.waiters, ch)
		g.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newInflightBarrier() *inflightBarrier {
	return &inflightBarrier{}
}

func (b *inflightBarrier) add() {
	b.mu.Lock()
	b.n++
	b.mu.Unlock()
}

func (b *inflightBarrier) done() {
	b.mu.Lock()
	if b.n > 0 {
		b.n--
	}
	if b.n == 0 {
		for _, ch := range b.waiters {
			close(ch)
		}
		b.waiters = nil
	}
	b.mu.Unlock()
}

func (b *inflightBarrier) wait(ctx context.Context) error {
	for {
		b.mu.Lock()
		if b.n == 0 {
			b.mu.Unlock()
			return nil
		}
		ch := make(chan struct{})
		b.waiters = append(b.waiters, ch)
		b.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func NewEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.Store == nil {
		return nil, errors.New("engine: store must not be nil")
	}
	if cfg.Collectors == nil {
		return nil, errors.New("engine: collector host must not be nil")
	}
	if cfg.Runner == nil {
		return nil, errors.New("engine: action runner must not be nil")
	}
	if cfg.ReminderPollInterval < 0 {
		return nil, errors.New("engine: reminder poll interval must not be negative")
	}
	if cfg.MaxDrainSteps < 0 {
		return nil, errors.New("engine: max drain steps must not be negative")
	}
	if cfg.ReminderPollInterval == 0 {
		cfg.ReminderPollInterval = defaultReminderPollInterval
	}
	if cfg.MaxDrainSteps == 0 {
		cfg.MaxDrainSteps = defaultMaxDrainSteps
	}
	if cfg.Tasks == nil {
		cfg.Tasks = spi.FailClosedTaskRunner{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	scheduler, err := NewPersistentReminderScheduler(cfg.Store, cfg.Store, cfg.Now)
	if err != nil {
		return nil, err
	}
	judgeCtx, judgeCancel := context.WithCancel(context.Background())
	taskCtx, taskCancel := context.WithCancel(context.Background())
	engine := &Engine{
		cfg:                   cfg,
		now:                   cfg.Now,
		scheduler:             scheduler,
		barrier:               newInflightBarrier(),
		units:                 make(map[string]*loadedUnit),
		gateActors:            make(map[string]*gategen.GateActor),
		timeoutActors:         make(map[string]*timeoutgen.TimeoutActor),
		reflexActors:          make(map[string]*reflexgen.ReflexActor),
		neuronActors:          make(map[string]*neurongen.NeuronActor),
		pendingNeuronTriggers: make(map[string]neuronTrigger),
		neuronConfigs:         make(map[string]map[string]lang.PlanNeuronNode),
		passiveWakeErrors:     make(map[string]error),
		pendingGateTriggers:   make(map[string]gateTrigger),
		expectedSnapshots:     make(map[expectedSnapshotKey]map[string]map[string]replay.GateSnapshot),
		judgeSeqs:             make(map[string]uint64),
		judgeCommittedSeqs:    make(map[judgeStateKey]uint64),
		judgeOrderLocks:       make(map[judgeStateKey]chan struct{}),
		judgeWriteLocks:       make(map[judgeStateKey]chan struct{}),
		judgeCtx:              judgeCtx,
		judgeCancel:           judgeCancel,
		judgeGate:             newJudgeTaskGate(),
		taskCtx:               taskCtx,
		taskCancel:            taskCancel,
		taskGate:              newJudgeTaskGate(),
		drainSem:              make(chan struct{}, 1),
		cutoverSems:           make(map[string]chan struct{}),
	}
	invoker := &engineInvoker{engine: engine}
	turnInvoker, _ := relay.NewTurnLockedInvoker(invoker)
	engine.bus = relay.NewInMemoryBus(turnInvoker, relay.BusOptions{DisableWakeWait: true})
	engine.pub = &routingPublisher{engine: engine, published: make(map[outboxKey]struct{})}
	return engine, nil
}

// SetOutboxPublishHookForTest intercepts outbox publication before relay delivery.
func (e *Engine) SetOutboxPublishHookForTest(fn func(context.Context, protocol.OutboxEnvelope) error) {
	e.outboxPublishHook = fn
}

// SetAckOutboxHookForTest intercepts relay ACK delivery to a source actor.
func (e *Engine) SetAckOutboxHookForTest(fn func(context.Context, string, string, relay.AckOutboxRequest) error) {
	e.ackOutboxHook = fn
}

// SetDrainInternalHookForTest intercepts an internal event after it is popped
// from the queue and before unit admission/freshness checks run.
func (e *Engine) SetDrainInternalHookForTest(fn func(isJudge bool)) {
	if fn == nil {
		e.drainInternalHook = nil
		return
	}
	e.drainInternalHook = func(internal engineInternalEvent) { fn(internal.isJudge) }
}

//nolint:funlen,gocognit // LoadUnit coordinates install, rollback, and pending cleanup as one transactional boundary.
func (e *Engine) LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(unitID) == "" {
		return errors.New("engine: unit ID must not be blank")
	}
	if plan == nil {
		return errors.New("engine: compiled plan must not be nil")
	}
	evaluator, err := replay.NewExprEvaluator(plan)
	if err != nil {
		return err
	}
	marker, err := e.readUnitMarker(ctx, unitID)
	if err != nil {
		return err
	}
	record, err := e.prepareUnitRecord(ctx, unitID, sourcePath, plan)
	if err != nil {
		return err
	}
	oldRecord, oldFound, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !oldFound {
		oldRecord = record
	}
	incarnation := marker.Incarnation
	needCutover := false
	resuming := false
	switch {
	case marker.PendingTarget != "" && marker.PendingTarget == plan.PlanRevision && record.PlanRevision == plan.PlanRevision:
		incarnation = marker.PendingIncarnation
		resuming = marker.PendingCleanup
		needCutover = true
	case marker.AppliedRevision != "" && marker.AppliedRevision != plan.PlanRevision:
		incarnation = marker.Incarnation + 1
		needCutover = true
	case marker.PendingCleanup:
		resuming = true
		needCutover = true
	}
	if needCutover {
		if resuming {
			if err := e.resumePersistedCutoverCleanup(ctx, unitID, oldRecord, incarnation); err != nil {
				return err
			}
		} else {
			newEpoch := record.AuthzEpoch
			if newEpoch == 0 {
				newEpoch = 1
			}
			if newEpoch <= oldRecord.AuthzEpoch {
				newEpoch = oldRecord.AuthzEpoch + 1
			}
			record.AuthzEpoch = newEpoch
			record.UpdatedAt = e.now().UTC().Truncate(time.Microsecond)
			if err := record.Validate(); err != nil {
				return err
			}
			applied := marker.AppliedRevision
			if applied == "" {
				applied = oldRecord.PlanRevision
			}
			pending := unitRuntimeMarker{
				Incarnation:        marker.Incarnation,
				AppliedRevision:    applied,
				PendingTarget:      plan.PlanRevision,
				PendingIncarnation: incarnation,
				PendingCleanup:     true,
			}
			if err := e.writeUnitMarker(ctx, unitID, pending); err != nil {
				return err
			}
			if err := e.cfg.Store.UpsertUnit(ctx, record); err != nil {
				_ = e.writeUnitMarker(ctx, unitID, marker)
				return err
			}
			legacy := &loadedUnit{unitID: unitID, record: oldRecord, incarnation: marker.Incarnation}
			cleanup, cleanupErr := e.cleanupCutoverState(ctx, unitID, legacy, oldRecord, newEpoch)
			_ = cleanup
			if cleanupErr != nil {
				return fmt.Errorf("engine: pending cutover cleanup for %q: %w", unitID, cleanupErr)
			}
		}
	}
	unit := newLoadedUnit(unitID, sourcePath, plan, evaluator, record)
	unit.incarnation = incarnation
	if needCutover && !resuming {
		if err := e.copyEventCursors(ctx, unitID, marker, unit); err != nil {
			return err
		}
	}
	unit.admitted.Store(true)
	e.mu.Lock()
	if existing := e.units[unitID]; existing != nil {
		e.mu.Unlock()
		return fmt.Errorf("engine: unit %q is already loaded", unitID)
	}
	e.units[unitID] = unit
	e.mu.Unlock()
	rollback := func() {
		e.mu.Lock()
		if e.units[unitID] == unit {
			delete(e.units, unitID)
		}
		e.mu.Unlock()
	}
	if err := e.hydrateGateSnapshots(ctx, unit); err != nil {
		rollback()
		return err
	}
	var started []string
	if record.Status == store.UnitStatusActive {
		started, err = e.startUnitCollectors(ctx, unit, nil)
		if err != nil {
			rollback()
			return err
		}
	}
	unit.collectorIDs = started
	nextMarker := unitRuntimeMarker{Incarnation: incarnation, AppliedRevision: plan.PlanRevision}
	if err := e.writeUnitMarker(ctx, unitID, nextMarker); err != nil {
		rollback()
		e.stopCollectorsDetached(ctx, started)
		return fmt.Errorf("engine: persist unit marker %q: %w", unitID, err)
	}
	e.neuronMu.Lock()
	e.neuronConfigs[unitID] = maps.Clone(unit.neuronByAddr)
	e.neuronMu.Unlock()
	if err := e.registerRouterUnit(unit); err != nil {
		rollback()
		e.stopCollectorsDetached(ctx, started)
		return err
	}
	return nil
}

func (e *Engine) resumePersistedCutoverCleanup(ctx context.Context, unitID string, oldRecord store.UnitRecord, incarnation uint64) error {
	legacy := &loadedUnit{unitID: unitID, record: oldRecord, incarnation: 0}
	if incarnation > 0 {
		legacy.incarnation = incarnation - 1
	}
	_, err := e.cleanupCutoverState(ctx, unitID, legacy, oldRecord, oldRecord.AuthzEpoch)
	return err
}

func (e *Engine) copyEventCursors(ctx context.Context, unitID string, marker unitRuntimeMarker, unit *loadedUnit) error {
	if unit.incarnation == 0 {
		return nil
	}
	for _, signalNode := range unit.plan.Signals {
		if isSnapshotSignal(signalNode.TypeName) {
			continue
		}
		oldID := UnitCollectorID(unitID, signalNode.Address)
		if marker.Incarnation > 0 {
			oldID = CutoverCollectorID(unitID, signalNode.Address, marker.AppliedRevision)
		}
		cursor, _, err := e.cfg.Store.LoadCursor(ctx, oldID)
		if err != nil {
			return err
		}
		if cursor == "" {
			continue
		}
		newID := CutoverCollectorID(unitID, signalNode.Address, unit.plan.PlanRevision)
		if err := e.cfg.Store.SaveCursor(ctx, newID, cursor); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) prepareUnitRecord(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) (store.UnitRecord, error) {
	now := e.now().UTC().Truncate(time.Microsecond)
	record, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return store.UnitRecord{}, err
	}
	if found && (record.Status == store.UnitStatusArchived || record.Status == store.UnitStatusResolved) {
		return store.UnitRecord{}, ErrUnitArchived
	}
	if !found {
		record = store.UnitRecord{
			UnitID:       unitID,
			PlanRevision: plan.PlanRevision,
			SourcePath:   sourcePath,
			Status:       store.UnitStatusActive,
			AuthzEpoch:   1,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
	} else {
		record.PlanRevision = plan.PlanRevision
		record.SourcePath = sourcePath
		if record.Status != store.UnitStatusDormant {
			record.Status = store.UnitStatusActive
		}
		if record.AuthzEpoch == 0 {
			record.AuthzEpoch = 1
		}
		if record.CreatedAt.IsZero() {
			record.CreatedAt = now
		}
		record.UpdatedAt = now
	}
	if err := record.Validate(); err != nil {
		return store.UnitRecord{}, err
	}
	if err := e.cfg.Store.UpsertUnit(ctx, record); err != nil {
		return store.UnitRecord{}, err
	}
	return record, nil
}

func (e *Engine) startUnitCollectors(ctx context.Context, unit *loadedUnit, admission *collectorAdmission) ([]string, error) {
	started := make([]string, 0, len(unit.plan.Signals))
	for idx := range unit.plan.Signals {
		spec := e.collectorSpecFor(unit, idx)
		sink := e.collectorSinkForUnit(unit, admission)
		if err := e.cfg.Collectors.Start(ctx, spec, sink); err != nil {
			if admission != nil {
				admission.abort()
			}
			e.stopCollectorsDetached(ctx, started)
			return nil, fmt.Errorf("engine: start collector %q: %w", spec.ID, err)
		}
		started = append(started, spec.ID)
	}
	unit.collectorIDs = started
	unit.collectorBySig = make(map[string]string, len(started))
	unit.collectorGuar = make(map[string]spi.DeliveryGuarantee, len(started))
	for _, signalNode := range unit.plan.Signals {
		unit.collectorBySig[signalNode.Address] = e.collectorIDFor(unit, signalNode.Address)
		unit.collectorGuar[signalNode.Address] = collectorGuarantee(signalNode.TypeName)
	}
	return started, nil
}

func (e *Engine) collectorIDFor(unit *loadedUnit, address string) string {
	if unit.incarnation > 0 {
		return CutoverCollectorID(unit.unitID, address, unit.plan.PlanRevision)
	}
	return UnitCollectorID(unit.unitID, address)
}

func (e *Engine) collectorSpecFor(unit *loadedUnit, idx int) spi.CollectorSpec {
	signalNode := unit.plan.Signals[idx]
	return spi.CollectorSpec{
		ID:           e.collectorIDFor(unit, signalNode.Address),
		Provider:     unit.providerName(signalNode.Provider),
		SignalType:   signalNode.TypeName,
		PollInterval: time.Duration(signalNode.PollIntervalNS),
		Execution:    signalNode.Execution,
		Guarantee:    collectorGuarantee(signalNode.TypeName),
	}
}

func (e *Engine) stopCollectorsDetached(ctx context.Context, collectorIDs []string) {
	if len(collectorIDs) == 0 {
		return
	}
	detachCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	for _, collectorID := range collectorIDs {
		_ = e.cfg.Collectors.Stop(detachCtx, collectorID)
	}
}

func (e *Engine) UnloadUnit(ctx context.Context, unitID, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	releaseEvent, err := e.acquireUnitEvent(ctx, unitID, true)
	if err != nil {
		return err
	}
	releaseLife, err := e.acquireUnitLifecycle(ctx, unitID)
	if err != nil {
		releaseEvent()
		return err
	}
	unit, collectorIDs, admitted := e.detachUnit(unitID)
	releaseLife()
	releaseEvent()
	if unit == nil {
		return nil
	}
	if admitted {
		defer e.bg.done()
	}
	detachCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	errs := e.retireLoadedUnit(detachCtx, unit, reason)
	e.syncRouterUnitStatus(unitID, store.UnitStatusArchived)
	e.evictUnitNeuronState(unitID)
	for _, collectorID := range collectorIDs {
		if err := e.cfg.Collectors.Stop(detachCtx, collectorID); err != nil {
			errs = append(errs, fmt.Errorf("engine: stop collector %q: %w", collectorID, err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) Recover(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, unit := range e.activeUnitsSnapshot() {
		if unit.lifecycleStatus() == store.UnitStatusResolved {
			return ErrUnitArchived
		}
		if err := e.hydrateGateSnapshots(ctx, unit); err != nil {
			return err
		}
	}
	if err := e.recoverOutboxes(ctx); err != nil {
		return err
	}
	if err := e.pub.flushDeferred(ctx); err != nil {
		return err
	}
	if err := e.drain(ctx); err != nil {
		return err
	}
	if err := e.recoverTimeouts(ctx); err != nil {
		return err
	}
	if err := e.recoverReflexes(ctx); err != nil {
		return err
	}
	return e.drain(ctx)
}

func (e *Engine) recoverOutboxes(ctx context.Context) error {
	for _, actorType := range []string{"gate", "timeout", "reflex", "neuron"} {
		actorIDs, err := e.cfg.Store.ListActors(ctx, actorType)
		if err != nil {
			return err
		}
		for _, actorID := range actorIDs {
			if actorType != "reflex" {
				unitID, _, _, ok := decodeActorID(actorID)
				if !ok {
					continue
				}
				unit := e.getUnit(unitID)
				if unit == nil || actorIDIncarnation(actorID) != unit.incarnation {
					continue
				}
			}
			if err := e.recoverActorOutbox(ctx, actorType, actorID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) recoverActorOutbox(ctx context.Context, actorType, actorID string) error {
	unitID, addr, key, ok := decodeActorID(actorID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil {
		return nil
	}
	var (
		dispatchErr error
		actorErr    error
	)
	switch actorType {
	case "gate":
		if _, exists := unit.gateByAddr[addr]; !exists {
			return nil
		}
		var actor *gategen.GateActor
		actor, actorErr = e.getGateActor(unit, addr, key)
		if actorErr == nil {
			dispatchErr = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
		}
	case "timeout":
		if _, exists := unit.timeoutByAddr[addr]; !exists {
			return nil
		}
		var actor *timeoutgen.TimeoutActor
		actor, actorErr = e.getTimeoutActor(unit, addr, key)
		if actorErr == nil {
			dispatchErr = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
		}
	case "reflex":
		if _, exists := unit.reflexByAddr[addr]; !exists {
			return nil
		}
		var actor *reflexgen.ReflexActor
		actor, actorErr = e.getReflexActor(unit, addr, key)
		if actorErr == nil {
			dispatchErr = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
		}
	case "neuron":
		if _, exists := unit.neuronByAddr[addr]; !exists {
			return nil
		}
		var actor *neurongen.NeuronActor
		actor, actorErr = e.getNeuronActor(unit, addr, key)
		if actorErr == nil {
			dispatchErr = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
		}
	default:
		return nil
	}
	if actorErr != nil {
		return actorErr
	}
	if dispatchErr != nil && !errors.Is(dispatchErr, actorrt.ErrPreconditionFailed) {
		return dispatchErr
	}
	return nil
}

func (e *Engine) recoverTimeouts(ctx context.Context) error {
	timeoutIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	if err != nil {
		return err
	}
	for _, actorID := range timeoutIDs {
		if err := e.recoverTimeoutReminder(ctx, actorID); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) recoverTimeoutReminder(ctx context.Context, actorID string) error {
	unitID, _, _, ok := decodeActorID(actorID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil || actorIDIncarnation(actorID) != unit.incarnation {
		return nil
	}
	if unit.lifecycleStatus() == store.UnitStatusDormant {
		return e.scheduler.Cancel(ctx, "timeout", actorID, actors.TimeoutDueReminder)
	}
	state, err := e.readTimeoutState(ctx, actorID)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	needsReminder := (state.Phase == timeoutdomain.PhaseArmed ||
		(state.Phase == timeoutdomain.PhaseExpired && state.RepeatEvery > 0)) && state.NextFireAt != nil
	if needsReminder {
		return e.scheduler.Schedule(ctx, "timeout", actorID, actors.TimeoutDueReminder, time.Second)
	}
	return e.scheduler.Cancel(ctx, "timeout", actorID, actors.TimeoutDueReminder)
}

func (e *Engine) recoverReflexes(ctx context.Context) error {
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		return err
	}
	for _, actorID := range reflexIDs {
		if err := e.recoverReflexReminder(ctx, actorID); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) recoverReflexReminder(ctx context.Context, actorID string) error {
	unitID, addr, _, ok := decodeActorID(actorID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil {
		return nil
	}
	persisted, err := e.readPersistedReflex(ctx, actorID)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	node := unit.reflexByAddr[addr]
	switch persisted.State.Phase {
	case reflexdomain.PhaseReconciling:
		return e.scheduleReflexRecovery(ctx, unit, actorID, persisted, node, true)
	case reflexdomain.PhaseDispatched:
		replayable := !persisted.State.Revoked &&
			(persisted.State.Mode == reflexdomain.ModeIdempotent || persisted.State.Mode == reflexdomain.ModeReconcilable)
		return e.scheduleReflexRecovery(ctx, unit, actorID, persisted, node, replayable)
	default:
		return e.scheduler.Cancel(ctx, "reflex", actorID, actors.ReflexRetryReminder)
	}
}

func (e *Engine) scheduleReflexRecovery(ctx context.Context, unit *loadedUnit, actorID string, persisted reflexgen.PersistedReflexDomain, node lang.PlanExternalNode, bind bool) error {
	if !bind {
		return e.scheduler.Cancel(ctx, "reflex", actorID, actors.ReflexRetryReminder)
	}
	if err := e.bindReflexOperation(unit, persisted, node); err != nil {
		return err
	}
	return e.scheduler.Schedule(ctx, "reflex", actorID, actors.ReflexRetryReminder, time.Second)
}

func (e *Engine) IngestEvent(ctx context.Context, unitID string, ev protocol.EventEnvelope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ev.Validate(); err != nil {
		return err
	}
	if err := rejectExternalTaskSignal(ev); err != nil {
		return err
	}
	unit := e.getUnit(unitID)
	if unit == nil {
		return nil
	}
	if err := e.routeIngestEvent(ctx, ev); err != nil {
		return err
	}
	if unit.lifecycleStatus() == store.UnitStatusDormant {
		return nil
	}
	return e.ingestEventForUnit(ctx, unit, ev)
}

func (e *Engine) ingestEventForUnit(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope) error {
	if unit == nil {
		return nil
	}
	if err := ev.Validate(); err != nil {
		return err
	}
	if err := rejectExternalTaskSignal(ev); err != nil {
		return err
	}
	release, err := e.acquireUnitEvent(ctx, unit.unitID, false)
	if err != nil {
		return err
	}
	current := e.getUnit(unit.unitID)
	if current != unit || unit.fenced.Load() {
		release()
		return nil
	}
	if !unit.admitted.Load() {
		release()
		return errUnitCutoverPending
	}
	if unit.lifecycleStatus() != store.UnitStatusActive {
		release()
		return nil
	}
	retireReason, err := e.processEventForUnit(ctx, unit, ev, eventEvalOverrides{}, false)
	if err == nil {
		e.dispatchJudges(ctx, unit.unitID, ev)
		e.dispatchTasks(ctx, unit.unitID, ev)
	}
	release()
	if err != nil {
		return err
	}
	if retireReason != "" {
		if err := e.retireUnitFromIngest(ctx, unit.unitID, retireReason); err != nil {
			return err
		}
	}
	drainErr := e.drain(ctx)
	if drainErr != nil && e.getUnit(unit.unitID) == nil && errors.Is(drainErr, context.Canceled) {
		return nil
	}
	return drainErr
}

func rejectExternalTaskSignal(ev protocol.EventEnvelope) error {
	if ev.SignalType == "task" {
		return fmt.Errorf("%w: signal_type %q is reserved for internal task completion", ErrReservedTaskSignal, ev.SignalType)
	}
	return nil
}

func (e *Engine) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.bg.reopen()
	e.judgeGate.reopen()
	e.taskGate.reopen()
	e.judgeMu.Lock()
	if e.judgeCtx == nil {
		e.judgeCtx, e.judgeCancel = context.WithCancel(context.Background())
	}
	e.judgeMu.Unlock()
	e.taskMu.Lock()
	if e.taskCtx == nil {
		e.taskCtx, e.taskCancel = context.WithCancel(context.Background())
	}
	e.taskMu.Unlock()
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return ErrEngineAlreadyRunning
	}
	pollCtx, cancel := context.WithCancel(context.Background())
	e.running = true
	e.pollCancel = cancel
	e.pollWG.Add(1)
	e.mu.Unlock()

	interval := e.cfg.ReminderPollInterval
	go func() {
		defer e.pollWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-pollCtx.Done():
				return
			case <-ticker.C:
				_ = e.TickNow(pollCtx)
			}
		}
	}()
	return nil
}

func (e *Engine) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.Lock()
	cancel := e.pollCancel
	e.pollCancel = nil
	e.running = false
	var collectorIDs []string
	for _, unit := range e.units {
		collectorIDs = append(collectorIDs, unit.collectorIDs...)
		unit.collectorIDs = nil
	}
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	e.judgeGate.close()
	e.judgeMu.Lock()
	judgeCancel := e.judgeCancel
	e.judgeCtx = nil
	e.judgeCancel = nil
	e.judgeMu.Unlock()
	if judgeCancel != nil {
		judgeCancel()
	}
	e.taskGate.close()
	e.taskMu.Lock()
	taskCancel := e.taskCancel
	e.taskCtx = nil
	e.taskCancel = nil
	e.taskMu.Unlock()
	if taskCancel != nil {
		taskCancel()
	}

	var errs []error
	if err := e.judgeGate.wait(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := e.taskGate.wait(ctx); err != nil {
		errs = append(errs, err)
	}
	if len(collectorIDs) > 0 {
		stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
		defer stopCancel()
		for _, collectorID := range collectorIDs {
			if err := e.cfg.Collectors.Stop(stopCtx, collectorID); err != nil {
				errs = append(errs, fmt.Errorf("engine: stop collector %q: %w", collectorID, err))
			}
		}
	}
	e.pollWG.Wait()
	e.bg.closeAndWait()
	return errors.Join(errs...)
}

func (e *Engine) TickNow(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	_, pollErr := e.scheduler.PollDue(ctx, e.dispatchReminder)
	drainErr := e.drain(ctx)
	return errors.Join(pollErr, drainErr)
}

func (e *Engine) collectorSink(unitID string) spi.EventSink {
	return func(ctx context.Context, ev protocol.EventEnvelope) error {
		unit := e.getUnit(unitID)
		if unit == nil {
			return nil
		}
		return e.ingestEventForUnit(ctx, unit, ev)
	}
}

func (e *Engine) collectorSinkForUnit(unit *loadedUnit, admission *collectorAdmission) spi.EventSink {
	return func(ctx context.Context, ev protocol.EventEnvelope) error {
		if err := admission.wait(ctx); err != nil {
			return err
		}
		if unit == nil {
			return nil
		}
		return e.ingestEventForUnit(ctx, unit, ev)
	}
}

//nolint:gocognit // drain serializes admitted events and retirement with cutover publication.
func (e *Engine) drain(ctx context.Context) error {
	select {
	case e.drainSem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-e.drainSem }()
	steps := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		steps++
		if steps > e.cfg.MaxDrainSteps {
			return ErrMaxDrainStepsExceeded
		}
		if err := e.barrier.wait(ctx); err != nil {
			return err
		}
		internal, ok := e.popInternalEvent()
		if !ok {
			return nil
		}
		if e.drainInternalHook != nil {
			e.drainInternalHook(internal)
		}
		ov := internal.evalOverrides()
		releaseEvent, err := e.acquireUnitEvent(ctx, internal.unitID, false)
		if err != nil {
			return err
		}
		unit := e.getUnit(internal.unitID)
		if unit == nil || unit.fenced.Load() || !unit.admitted.Load() ||
			(internal.unit != nil && internal.unit != unit) {
			releaseEvent()
			continue
		}
		if internal.isJudge {
			if err := e.drainJudgeInternal(ctx, unit, internal, ov, releaseEvent); err != nil {
				return err
			}
			continue
		}
		if internal.isTask && !e.taskUnitActive(internal.unitID, internal.taskEpoch, internal.taskGeneration) {
			releaseEvent()
			continue
		}
		retireReason, processErr := e.processEventForUnit(ctx, unit, internal.ev, ov, false)
		e.dispatchJudgesAfterTask(ctx, unit.unitID, internal, processErr)
		if processErr == nil && !internal.isTask && !internal.isJudge {
			e.dispatchTasksWithOverrides(ctx, unit.unitID, internal.ev, ov)
		}
		releaseEvent()
		if processErr != nil {
			return processErr
		}
		if retireReason != "" {
			if err := e.retireUnitFromIngest(ctx, unit.unitID, retireReason); err != nil {
				return err
			}
		}
	}
}

func (e *Engine) drainJudgeInternal(ctx context.Context, unit *loadedUnit, internal engineInternalEvent, ov eventEvalOverrides, releaseEvent func()) error {
	releaseOrder, err := e.acquireJudgeOrder(ctx, internal.judgeKey)
	if err != nil {
		releaseEvent()
		return err
	}
	if !e.judgeCompletionFresh(internal) {
		releaseOrder()
		releaseEvent()
		return nil
	}
	retireReason, processErr := e.processEventForUnit(ctx, unit, internal.ev, ov, true)
	releaseOrder()
	if processErr != nil {
		releaseEvent()
		return processErr
	}
	e.dispatchTasksWithOverrides(ctx, unit.unitID, internal.ev, ov)
	releaseEvent()
	if retireReason != "" {
		return e.retireUnitFromIngest(ctx, unit.unitID, retireReason)
	}
	return nil
}

func (internal engineInternalEvent) evalOverrides() eventEvalOverrides {
	return eventEvalOverrides{
		selfEvent:         internal.selfEvent,
		selfResult:        internal.selfResult,
		judgeAnswers:      internal.judgeAnswers,
		taskResults:       internal.taskResults,
		expectedSnapshots: internal.expectedSnapshots,
	}
}

type eventEvalOverrides struct {
	selfEvent         map[string]any
	selfResult        map[string]any
	judgeAnswers      map[string]any
	taskResults       map[string]map[string]any
	expectedSnapshots map[string]map[string]replay.GateSnapshot
	boundGate         string
}

func (o eventEvalOverrides) apply(base replay.EvalContext) replay.EvalContext {
	if o.selfResult != nil {
		base.SelfResult = o.selfResult
	}
	if o.judgeAnswers != nil {
		base.JudgeAnswers = o.judgeAnswers
	}
	if o.taskResults != nil {
		base.TaskResults = o.taskResults
	}
	if o.boundGate != "" {
		base.BoundGate = o.boundGate
	}
	return base
}

func (e *Engine) processEventForUnit(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, ov eventEvalOverrides, isolateErrors bool) (string, error) {
	evMap := buildEventMap(ev)
	if ov.selfEvent != nil {
		evMap = ov.selfEvent
	}
	if !isolateErrors {
		if err := e.processGates(ctx, unit, ev, evMap, ov, false); err != nil {
			return "", err
		}
		if err := e.processSignalReflexes(ctx, unit, ev, evMap, ov); err != nil {
			return "", err
		}
		if err := e.processNeuronsForEvent(ctx, unit, ev, evMap, ov); err != nil {
			return "", err
		}
		if err := e.pub.flushDeferred(ctx); err != nil {
			return "", err
		}
		return e.evaluateRetire(ctx, unit, ev, evMap, ov)
	}
	var errs []error
	if err := e.processGates(ctx, unit, ev, evMap, ov, true); err != nil {
		errs = append(errs, err)
	}
	if err := e.processSignalReflexes(ctx, unit, ev, evMap, ov); err != nil {
		errs = append(errs, err)
	}
	if err := e.processNeuronsForEvent(ctx, unit, ev, evMap, ov); err != nil {
		errs = append(errs, err)
	}
	if err := e.pub.flushDeferred(ctx); err != nil {
		errs = append(errs, err)
	}
	retireReason, retireErr := e.evaluateRetire(ctx, unit, ev, evMap, ov)
	if retireErr != nil {
		errs = append(errs, retireErr)
	}
	return retireReason, errors.Join(errs...)
}

func (e *Engine) processGates(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides, isolateErrors bool) error {
	var errs []error
	for _, gateNode := range unit.plan.Gates {
		gateErrs, fatal := e.processGateNode(ctx, unit, gateNode, ev, evMap, ov, isolateErrors)
		if fatal != nil {
			return fatal
		}
		errs = append(errs, gateErrs...)
	}
	return errors.Join(errs...)
}

func (e *Engine) processGateNode(ctx context.Context, unit *loadedUnit, gateNode lang.PlanGateNode, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides, isolateErrors bool) ([]error, error) {
	matchedSlots := matchedGateSlots(gateNode, ev)
	if len(matchedSlots) == 0 {
		return nil, nil
	}
	onSlot := gateOnSlotValues(matchedSlots, ev, evMap, ov)
	keys, err := gateSlotKeys(unit, gateNode, matchedSlots, ev, evMap, onSlot, ov)
	if err != nil {
		if !isolateErrors {
			return nil, err
		}
		return []error{err}, nil
	}
	var errs []error
	for _, key := range keys {
		keyErrs, fatal := e.processGateKey(ctx, unit, gateNode, key, onSlot, ev, evMap, ov, isolateErrors)
		if fatal != nil {
			return nil, fatal
		}
		errs = append(errs, keyErrs...)
	}
	return errs, nil
}

func gateOnSlotValues(matchedSlots []lang.PlanGateOnSlot, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides) map[string]map[string]any {
	onSlot := make(map[string]map[string]any, len(matchedSlots))
	for _, slot := range matchedSlots {
		slotValue := evMap
		if (ev.SignalType == "judge" || ev.SignalType == "task") && ov.selfResult != nil {
			slotValue = mergeEventAndResult(evMap, ov.selfResult)
		}
		onSlot[slot.Name] = slotValue
	}
	return onSlot
}

func (e *Engine) processGateKey(ctx context.Context, unit *loadedUnit, gateNode lang.PlanGateNode, key string, onSlot map[string]map[string]any, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides, isolateErrors bool) ([]error, error) {
	obsCtx := ov.apply(replay.EvalContext{
		SelfKey:   key,
		BoundGate: gateNode.Address,
		SelfEvent: evMap,
		OnSlot:    onSlot,
		Gates:     unit.copyGateSnapshots(),
	})
	observations, err := unit.eval.EvalGateObservations(gateNode.Address, obsCtx)
	if err != nil {
		if !isolateErrors {
			return nil, err
		}
		return []error{err}, nil
	}
	if len(observations) == 0 {
		return nil, nil
	}
	if err := e.applyGateEvent(ctx, unit, gateNode, key, observations, ev, evMap, ov); err != nil {
		if !isolateErrors {
			return nil, err
		}
		return []error{err}, nil
	}
	return nil, nil
}

func mergeEventAndResult(eventMap, resultMap map[string]any) map[string]any {
	merged := make(map[string]any, len(eventMap)+len(resultMap))
	for key, value := range eventMap {
		merged[key] = value
	}
	for key, value := range resultMap {
		merged[key] = value
	}
	return merged
}

func matchedGateSlots(gateNode lang.PlanGateNode, ev protocol.EventEnvelope) []lang.PlanGateOnSlot {
	matched := make([]lang.PlanGateOnSlot, 0, len(gateNode.OnSlots))
	for _, slot := range gateNode.OnSlots {
		if eventMatchesOn(slot.FromExpr, ev) {
			matched = append(matched, slot)
		}
	}
	return matched
}

func gateSlotKeys(unit *loadedUnit, gateNode lang.PlanGateNode, matchedSlots []lang.PlanGateOnSlot, ev protocol.EventEnvelope, evMap map[string]any, onSlot map[string]map[string]any, ov eventEvalOverrides) ([]string, error) {
	keys := make([]string, 0, len(matchedSlots))
	seenKeys := make(map[string]struct{}, len(matchedSlots))
	for _, slot := range matchedSlots {
		keyCtx := ov.apply(replay.EvalContext{
			SelfKey:   ev.ResourceKey,
			SelfEvent: evMap,
			OnSlot:    onSlot,
			Gates:     unit.copyGateSnapshots(),
		})
		key, err := unit.eval.EvalSlotKey(gateNode.Address, slot.Name, keyCtx)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(slot.WhenExpr) != "" {
			whenCtx := keyCtx
			whenCtx.SelfKey = key
			whenCtx.BoundGate = gateNode.Address
			match, err := unit.eval.EvalSlotWhen(gateNode.Address, slot.Name, whenCtx)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		if _, exists := seenKeys[key]; !exists {
			seenKeys[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

func (e *Engine) processSignalReflexes(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides) error {
	for _, reflexNode := range unit.plan.Reflexes {
		if !eventMatchesOn(reflexNode.OnExpr, ev) {
			continue
		}
		triggerKey := "signal:" + ev.EventID
		if strings.TrimSpace(triggerKey) == "signal:" {
			triggerKey = "signal"
		}
		if err := e.dispatchReflex(ctx, unit, reflexNode, ev.ResourceKey, "", ev.EventID, evMap, triggerKey, ov.expectedSnapshots, ov); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) applyGateEvent(ctx context.Context, unit *loadedUnit, gateNode lang.PlanGateNode, key string, observations []gatedomain.SlotObservation, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides) error {
	actorID := unit.actorID(gateNode.Address, key)
	actor, err := e.getGateActor(unit, gateNode.Address, key)
	if err != nil {
		return err
	}
	operationID := fmt.Sprintf("gate:%s:%s", actorID, ev.EventID)
	result, err := actor.ApplyEvent(ctx, actors.GateApplyReq{
		Observations: observations,
		LogicalNow:   e.now(),
		DownstreamID: actorID,
		OperationID:  operationID,
	})
	if err != nil {
		_ = e.pub.flushDeferred(ctx)
		return err
	}
	if err := e.refreshGateSnapshot(ctx, unit, gateNode.Address, key, result); err != nil {
		_ = e.pub.flushDeferred(ctx)
		return err
	}
	if len(result.Rising) > 0 {
		e.cacheExpectedSnapshots(actorID, operationID, unit.copyGateSnapshots())
		e.setPendingGateTrigger(actorID, gateTrigger{
			rising:       slices.Clone(result.Rising),
			eventMap:     evMap,
			eventID:      ev.EventID,
			selfResult:   ov.selfResult,
			judgeAnswers: ov.judgeAnswers,
			taskResults:  ov.taskResults,
		})
	}
	timeoutErr := e.applyTimeoutsForGate(ctx, unit, gateNode.Address, key)
	flushErr := e.pub.flushDeferred(ctx)
	return errors.Join(timeoutErr, flushErr)
}

func (e *Engine) applyTimeoutsForGate(ctx context.Context, unit *loadedUnit, gateAddr, key string) error {
	for _, timeoutNode := range unit.plan.Timeouts {
		boundGate := unit.timeoutGate[timeoutNode.Address]
		if boundGate == "" || boundGate != gateAddr {
			continue
		}
		evalCtx := replay.EvalContext{
			SelfKey:   key,
			BoundGate: gateAddr,
			Gates:     unit.copyGateSnapshots(),
		}
		active, err := unit.eval.EvalTimeoutWhile(timeoutNode.Address, evalCtx)
		if err != nil {
			return err
		}
		if err := e.applyTimeoutCondition(ctx, unit, timeoutNode, key, active); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) applyTimeoutCondition(ctx context.Context, unit *loadedUnit, node lang.PlanTimeoutNode, key string, active bool) error {
	actorID := unit.actorID(node.Address, key)
	state, err := e.readTimeoutState(ctx, actorID)
	if err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return err
	}
	phase := timeoutdomain.PhaseIdle
	if err == nil {
		phase = state.Phase
	}
	if active {
		if phase == "" || phase == timeoutdomain.PhaseIdle {
			actor, actorErr := e.getTimeoutActor(unit, node.Address, key)
			if actorErr != nil {
				return actorErr
			}
			_, armErr := actor.Arm(ctx, actors.TimeoutArmReq{
				LogicalNow:  e.now(),
				After:       time.Duration(node.AfterNS),
				RepeatEvery: time.Duration(node.RepeatEveryNS),
			})
			if armErr != nil && !errors.Is(armErr, actorrt.ErrPreconditionFailed) {
				return armErr
			}
		}
		return nil
	}
	if phase == timeoutdomain.PhaseArmed || phase == timeoutdomain.PhaseExpired {
		actor, actorErr := e.getTimeoutActor(unit, node.Address, key)
		if actorErr != nil {
			return actorErr
		}
		_, disarmErr := actor.Disarm(ctx, actors.TimeoutDisarmReq{LogicalNow: e.now()})
		if disarmErr != nil && !errors.Is(disarmErr, actorrt.ErrPreconditionFailed) {
			return disarmErr
		}
	}
	return nil
}

func (e *Engine) evaluateRetire(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides) (string, error) {
	for idx, rule := range unit.plan.RetireRules {
		if !eventMatchesOn(rule.OnExpr, ev) {
			continue
		}
		if strings.TrimSpace(rule.WhenExpr) != "" {
			evalCtx := ov.apply(replay.EvalContext{
				SelfKey:   ev.ResourceKey,
				SelfEvent: evMap,
				Gates:     unit.copyGateSnapshots(),
			})
			ok, err := unit.eval.EvalRetireWhen(idx, evalCtx)
			if err != nil {
				return "", err
			}
			if !ok {
				continue
			}
		}
		return rule.Reason, nil
	}
	return "", nil
}

func (e *Engine) dispatchReminder(ctx context.Context, rec store.ReminderRecord) error {
	unitID, addr, key, ok := decodeActorID(rec.ActorID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil {
		return nil
	}
	if unit.lifecycleStatus() == store.UnitStatusResolved {
		return nil
	}
	if rec.ActorType == "timeout" && unit.lifecycleStatus() == store.UnitStatusDormant {
		return nil
	}
	switch rec.ActorType {
	case "timeout":
		if actorIDIncarnation(rec.ActorID) != unit.incarnation {
			return nil
		}
		if unit.timeoutByAddr[addr].Address == "" {
			return nil
		}
		return e.dispatchTimeoutReminder(ctx, unit, addr, key, rec)
	case "reflex":
		return e.dispatchReflexReminder(ctx, unit, addr, key, rec)
	case "gate":
		if actorIDIncarnation(rec.ActorID) != unit.incarnation {
			return nil
		}
		if unit.gateByAddr[addr].Address == "" {
			return nil
		}
		return e.dispatchGateReminder(ctx, unit, addr, key, rec)
	case "neuron":
		if actorIDIncarnation(rec.ActorID) != unit.incarnation {
			return nil
		}
		if _, exists := unit.neuronByAddr[addr]; !exists {
			return nil
		}
		return e.dispatchNeuronReminder(ctx, unit, addr, key, rec)
	default:
		return nil
	}
}

func (e *Engine) dispatchTimeoutReminder(ctx context.Context, unit *loadedUnit, addr, key string, rec store.ReminderRecord) error {
	if rec.Name == actors.TimeoutDueReminder {
		return e.dispatchTimeoutTick(ctx, unit, addr, key, rec)
	}
	if rec.Name != actorrt.DefaultAckReminderName {
		return nil
	}
	actor, err := e.getTimeoutActor(unit, addr, key)
	if err != nil {
		return err
	}
	dispatchErr := actor.DispatchReminder(ctx, rec.Name)
	flushErr := e.pub.flushDeferred(ctx)
	if dispatchErr != nil && !errors.Is(dispatchErr, actorrt.ErrPreconditionFailed) {
		return errors.Join(dispatchErr, flushErr)
	}
	return flushErr
}

func (e *Engine) dispatchTimeoutTick(ctx context.Context, unit *loadedUnit, addr, key string, rec store.ReminderRecord) error {
	actor, err := e.getTimeoutActor(unit, addr, key)
	if err != nil {
		return err
	}
	operationID := fmt.Sprintf("timeout:%s:%s:%d:%d", rec.ActorID, rec.Name, rec.TickGen, rec.DueAt.UTC().UnixNano())
	effect, tickErr := actor.OnTick(ctx, actors.TimeoutTickReq{
		TickGen:      rec.TickGen,
		LogicalNow:   e.now(),
		DownstreamID: rec.ActorID,
		OperationID:  operationID,
	})
	if tickErr == nil && effect.Kind == timeoutdomain.EffectExpire {
		e.cacheExpectedSnapshots(rec.ActorID, operationID, unit.copyGateSnapshots())
	}
	flushErr := e.pub.flushDeferred(ctx)
	if tickErr != nil && !errors.Is(tickErr, actorrt.ErrPreconditionFailed) {
		return errors.Join(tickErr, flushErr)
	}
	return flushErr
}

func (e *Engine) dispatchReflexReminder(ctx context.Context, unit *loadedUnit, addr, key string, rec store.ReminderRecord) error {
	if rec.Name != actors.ReflexRetryReminder && rec.Name != actorrt.DefaultAckReminderName {
		return nil
	}
	actor, err := e.getReflexActor(unit, addr, key)
	if err != nil {
		return err
	}
	dispatchErr := actor.DispatchReminder(ctx, rec.Name)
	if errors.Is(dispatchErr, actorrt.ErrPreconditionFailed) {
		return nil
	}
	return dispatchErr
}

func (e *Engine) dispatchGateReminder(ctx context.Context, unit *loadedUnit, addr, key string, rec store.ReminderRecord) error {
	if rec.Name != actorrt.DefaultAckReminderName {
		return nil
	}
	actor, err := e.getGateActor(unit, addr, key)
	if err != nil {
		return err
	}
	dispatchErr := actor.DispatchReminder(ctx, rec.Name)
	flushErr := e.pub.flushDeferred(ctx)
	if dispatchErr != nil && !errors.Is(dispatchErr, actorrt.ErrPreconditionFailed) {
		return errors.Join(dispatchErr, flushErr)
	}
	return flushErr
}

func expectedReflexDigests(unit *loadedUnit, address string, evalCtx replay.EvalContext, expectedSnapshots map[string]map[string]replay.GateSnapshot, currentDigests map[string]string) (map[string]string, error) {
	if expectedSnapshots == nil {
		return currentDigests, nil
	}
	expectedCtx := evalCtx
	expectedCtx.Gates = expectedSnapshots
	_, expected, err := unit.eval.EvalReflexRequire(address, expectedCtx)
	if err != nil {
		return nil, err
	}
	return expected, nil
}

func (e *Engine) dispatchReflex(ctx context.Context, unit *loadedUnit, node lang.PlanExternalNode, key, boundGate, eventID string, evMap map[string]any, triggerKey string, expectedSnapshots map[string]map[string]replay.GateSnapshot, ov eventEvalOverrides) error {
	return e.dispatchReflexWithExtras(ctx, unit, node, key, boundGate, eventID, evMap, triggerKey, expectedSnapshots, ov, nil)
}

func (e *Engine) dispatchReflexWithExtras(ctx context.Context, unit *loadedUnit, node lang.PlanExternalNode, key, boundGate, eventID string, evMap map[string]any, triggerKey string, expectedSnapshots map[string]map[string]replay.GateSnapshot, ov eventEvalOverrides, extras map[string]any) error {
	selfEvent := mergeEvalMaps(evMap, extras)
	evalCtx := ov.apply(replay.EvalContext{
		SelfKey:   key,
		BoundGate: boundGate,
		SelfEvent: selfEvent,
		Gates:     unit.copyGateSnapshots(),
	})
	if strings.TrimSpace(node.WhenExpr) != "" {
		when, err := unit.eval.EvalReflexWhen(node.Address, evalCtx)
		if err != nil {
			return err
		}
		if !when {
			return nil
		}
	}
	conditionMet, currentDigests, err := unit.eval.EvalReflexRequire(node.Address, evalCtx)
	if err != nil {
		return err
	}
	expectedDigests, err := expectedReflexDigests(unit, node.Address, evalCtx, expectedSnapshots, currentDigests)
	if err != nil {
		return err
	}
	attrs, err := unit.eval.EvalReflexAttrs(node.Address, evalCtx)
	if err != nil {
		return err
	}
	attrs = mergeEvalMaps(attrs, extras)
	payload, err := json.Marshal(attrs)
	if err != nil {
		return err
	}
	authzEpoch := unit.record.AuthzEpoch
	if authzEpoch == 0 {
		authzEpoch = 1
	}
	request, err := e.buildReflexActionRequest(unit, node, key, eventID, triggerKey, authzEpoch, payload)
	if err != nil {
		return err
	}
	actorKey := key + "|" + triggerKey
	actor, err := e.getReflexActor(unit, node.Address, actorKey)
	if err != nil {
		return err
	}
	if persisted, stateErr := e.readPersistedReflex(ctx, encodeActorID(unit.unitID, node.Address, actorKey)); stateErr == nil {
		if persisted.State.OperationID != "" &&
			persisted.State.Causal.EventID == eventID &&
			persisted.State.Causal.ResourceKey == key {
			request.Causal.OperationID = persisted.State.OperationID
		}
	} else if !errors.Is(stateErr, actorrt.ErrStateNotFound) {
		return stateErr
	}
	require, err := e.reflexRequireSnapshot(ctx, unit.unitID, node.Address, key, node, reflexdomain.RequireSnapshot{
		ActiveAuthzEpoch: authzEpoch,
		ConditionMet:     conditionMet,
		ExpectedDigests:  expectedDigests,
		CurrentDigests:   currentDigests,
	})
	if err != nil {
		return err
	}
	decision, err := actor.EvaluateAndDispatch(ctx, actors.ReflexDispatchReq{
		ActionSpec: request,
		Require:    require,
	})
	if errors.Is(err, actorrt.ErrPreconditionFailed) {
		return nil
	}
	if err != nil {
		return err
	}
	if decision.Kind == reflexdomain.DecisionSuppressedCooldown {
		return e.recordReflexCooldownSuppression(ctx, unit.unitID, node.Address, key)
	}
	return nil
}

func mergeEvalMaps(base, extras map[string]any) map[string]any {
	if len(extras) == 0 {
		return base
	}
	merged := make(map[string]any, len(base)+len(extras))
	for name, value := range base {
		merged[name] = value
	}
	for name, value := range extras {
		merged[name] = value
	}
	return merged
}

func (e *Engine) buildReflexActionRequest(unit *loadedUnit, node lang.PlanExternalNode, key, eventID, triggerKey string, authzEpoch uint64, payload []byte) (spi.ActionRequest, error) {
	operationID := fmt.Sprintf("reflex:%s:%s:%s:%s", unit.plan.PlanRevision, node.Address, key, triggerKey)
	request := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:      key,
			EventID:          eventID,
			OperationID:      operationID,
			PlanRevision:     unit.plan.PlanRevision,
			SnapshotRevision: 1,
			AuthzEpoch:       authzEpoch,
		},
		Provider:    unit.providerName(node.Provider),
		ActionType:  node.TypeName,
		Idempotency: node.Idempotency,
		Execution:   node.Execution,
		Timeout:     time.Duration(node.TimeoutNS),
		PayloadJSON: payload,
	}
	if err := request.Validate(); err != nil {
		return spi.ActionRequest{}, err
	}
	return request, nil
}

func (e *Engine) reflexRequireSnapshot(ctx context.Context, unitID, reflexAddr, resourceKey string, node lang.PlanExternalNode, base reflexdomain.RequireSnapshot) (reflexdomain.RequireSnapshot, error) {
	record, err := e.readReflexCooldown(ctx, unitID, reflexAddr, resourceKey)
	if err != nil {
		return reflexdomain.RequireSnapshot{}, err
	}
	cooldown := time.Duration(node.CooldownNS)
	if !record.LastSucceededAt.IsZero() {
		lastSucceededAt := record.LastSucceededAt
		base.LastSucceededAt = &lastSucceededAt
		deadline := record.Deadline
		if deadline.IsZero() && record.CooldownNS > 0 {
			deadline = lastSucceededAt.Add(time.Duration(record.CooldownNS))
		}
		if !deadline.IsZero() {
			if remaining := deadline.Sub(e.now()); remaining > cooldown {
				cooldown = remaining
			}
		}
	}
	base.Cooldown = cooldown
	return base, nil
}

func (e *Engine) handleGateTrigger(ctx context.Context, sourceGateID, outboxOperationID string) error {
	unitID, gateAddr, key, incarnation, ok := decodeActorIDWithInc(sourceGateID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil || incarnation != unit.incarnation || unit.gateByAddr[gateAddr].Address == "" {
		return nil
	}
	trigger, hasTrigger := e.takePendingGateTrigger(sourceGateID)
	state, err := e.readGateState(ctx, sourceGateID)
	if err != nil {
		return err
	}
	unit.setGateSnapshot(gateAddr, key, snapshotFromGateState(state, gatedomain.ApplyResult{}))
	rising := slices.Clone(trigger.rising)
	if !hasTrigger {
		rising = truePins(state.Pins)
	}
	if len(rising) == 0 {
		return nil
	}
	expectedSnapshots := e.expectedSnapshotsFor(sourceGateID, outboxOperationID)
	slices.Sort(rising)
	for _, pin := range rising {
		normalized := risingEventKey(gateAddr, pin)
		eventID := trigger.eventID
		if eventID == "" {
			eventID = "gate:" + sourceGateID + ":" + pin
		}
		triggerBase := outboxOperationID
		if triggerBase == "" {
			triggerBase = eventID
		}
		triggerKey := "gate:" + pin + ":" + triggerBase
		triggerOV := eventEvalOverrides{
			selfEvent:    trigger.eventMap,
			selfResult:   trigger.selfResult,
			judgeAnswers: trigger.judgeAnswers,
			taskResults:  trigger.taskResults,
			boundGate:    gateAddr,
		}
		for _, node := range unit.reflexByRising[normalized] {
			if err := e.dispatchReflex(ctx, unit, node, key, gateAddr, eventID, trigger.eventMap, triggerKey, expectedSnapshots, triggerOV); err != nil {
				return err
			}
		}
		if nodes := unit.taskByRising[normalized]; len(nodes) > 0 {
			synthetic := protocol.EventEnvelope{
				EventID:      eventID,
				RootEventIDs: []string{eventID},
				ObservedAt:   e.now().UTC(),
				SignalType:   "gate",
				SignalName:   gateAddr + "." + pin,
				ResourceKey:  key,
				Payload:      []byte(`{"event_kind":"gate.rising"}`),
			}
			if validateErr := synthetic.Validate(); validateErr == nil {
				e.dispatchTaskNodes(ctx, unit, nodes, synthetic, triggerOV)
			}
		}
	}
	return nil
}

func (e *Engine) handleTimeoutTrigger(ctx context.Context, sourceTimeoutID, outboxOperationID string) error {
	unitID, timeoutAddr, key, incarnation, ok := decodeActorIDWithInc(sourceTimeoutID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil || incarnation != unit.incarnation || unit.timeoutByAddr[timeoutAddr].Address == "" {
		return nil
	}
	state, err := e.readTimeoutState(ctx, sourceTimeoutID)
	if err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return err
	}
	triggerKey := fmt.Sprintf("timeout:%s:%d:%d", sourceTimeoutID, state.Generation, state.FireCount)
	boundGate := unit.timeoutGate[timeoutAddr]
	expectedSnapshots := e.expectedSnapshotsFor(sourceTimeoutID, outboxOperationID)
	for _, node := range unit.reflexByTimer[timeoutAddr] {
		if err := e.dispatchReflex(ctx, unit, node, key, boundGate, triggerKey, nil, triggerKey, expectedSnapshots, eventEvalOverrides{}); err != nil {
			return err
		}
	}
	elapsed := ""
	if state.ArmedAt != nil {
		elapsed = e.now().Sub(*state.ArmedAt).String()
	}
	payload, marshalErr := json.Marshal(map[string]any{"event_kind": "timeout.expired", "elapsed": elapsed})
	if marshalErr != nil {
		return marshalErr
	}
	synthetic := protocol.EventEnvelope{
		EventID:      triggerKey,
		RootEventIDs: []string{triggerKey},
		ObservedAt:   e.now().UTC(),
		SignalType:   "timeout",
		SignalName:   timeoutAddr + ".expired",
		ResourceKey:  key,
		Payload:      payload,
	}
	if validateErr := synthetic.Validate(); validateErr == nil {
		e.dispatchMatchingTasks(ctx, unit, synthetic, eventEvalOverrides{boundGate: boundGate})
	}
	return nil
}

func (e *Engine) handleReflexDownstream(ctx context.Context, payload []byte) error {
	sourceType, sourceID, _, err := sourceActorFromPayload(payload)
	if err != nil {
		return err
	}
	if sourceType != "reflex" || strings.TrimSpace(sourceID) == "" {
		return fmt.Errorf("engine: reflex downstream payload missing reflex source")
	}
	unitID, reflexAddr, key, ok := decodeActorID(sourceID)
	if !ok {
		return fmt.Errorf("engine: invalid reflex actor ID %q", sourceID)
	}
	resourceKey := key
	succeededAt := e.now().UTC()
	if persisted, stateErr := e.readPersistedReflex(ctx, sourceID); stateErr == nil {
		if persistedKey := persisted.State.Causal.ResourceKey; strings.TrimSpace(persistedKey) != "" {
			resourceKey = persistedKey
		}
		if persisted.State.LastSucceededAt != nil && !persisted.State.LastSucceededAt.IsZero() {
			succeededAt = persisted.State.LastSucceededAt.UTC()
		}
	} else if !errors.Is(stateErr, actorrt.ErrStateNotFound) {
		return stateErr
	}
	eventID := "reflex.succeeded:" + sourceID
	synthetic := protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   e.now().UTC(),
		SignalType:   "reflex",
		SignalName:   reflexAddr + ".succeeded",
		ResourceKey:  resourceKey,
		Payload:      []byte(`{"event_kind":"reflex.succeeded"}`),
	}
	if err := synthetic.Validate(); err != nil {
		return err
	}
	if err := e.recordReflexCooldownSuccess(ctx, unitID, reflexAddr, resourceKey, succeededAt); err != nil {
		return err
	}
	unit := e.getUnit(unitID)
	e.internalMu.Lock()
	e.internalEvents = append(e.internalEvents, engineInternalEvent{unitID: unitID, unit: unit, ev: synthetic})
	hook := e.internalHook
	e.internalMu.Unlock()
	if hook != nil {
		hook(engineInternalEvent{unitID: unitID, unit: unit, ev: synthetic})
	}
	return nil
}

func (e *Engine) reflexCooldownManager(unitID, reflexAddr, resourceKey string) (actorrt.StateManager, error) {
	return e.cfg.Store.StateManager("reflex_cooldown", encodeActorID(unitID, reflexAddr, resourceKey))
}

func (e *Engine) readReflexCooldown(ctx context.Context, unitID, reflexAddr, resourceKey string) (reflexCooldownRecord, error) {
	sm, err := e.reflexCooldownManager(unitID, reflexAddr, resourceKey)
	if err != nil {
		return reflexCooldownRecord{}, err
	}
	var record reflexCooldownRecord
	if err := sm.Get(ctx, keyReflexCooldown, &record); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return reflexCooldownRecord{}, nil
		}
		return reflexCooldownRecord{}, err
	}
	return record, nil
}

func (e *Engine) recordReflexCooldownSuccess(ctx context.Context, unitID, reflexAddr, resourceKey string, succeededAt time.Time) error {
	record, err := e.readReflexCooldown(ctx, unitID, reflexAddr, resourceKey)
	if err != nil {
		return err
	}
	duration := e.reflexCooldownDuration(unitID, reflexAddr)
	record.LastSucceededAt = succeededAt.UTC()
	record.CooldownNS = int64(duration)
	if duration > 0 {
		record.Deadline = succeededAt.UTC().Add(duration)
	} else {
		record.Deadline = time.Time{}
	}
	record.UpdatedAt = e.now().UTC()
	return e.saveReflexCooldown(ctx, unitID, reflexAddr, resourceKey, record)
}

func (e *Engine) recordReflexCooldownSuppression(ctx context.Context, unitID, reflexAddr, resourceKey string) error {
	record, err := e.readReflexCooldown(ctx, unitID, reflexAddr, resourceKey)
	if err != nil {
		return err
	}
	record.SuppressedCount++
	record.UpdatedAt = e.now().UTC()
	return e.saveReflexCooldown(ctx, unitID, reflexAddr, resourceKey, record)
}

func (e *Engine) saveReflexCooldown(ctx context.Context, unitID, reflexAddr, resourceKey string, record reflexCooldownRecord) error {
	sm, err := e.reflexCooldownManager(unitID, reflexAddr, resourceKey)
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, keyReflexCooldown, record); err != nil {
		return err
	}
	return sm.Save(ctx)
}

func (e *Engine) popInternalEvent() (engineInternalEvent, bool) {
	e.internalMu.Lock()
	defer e.internalMu.Unlock()
	if len(e.internalEvents) == 0 {
		return engineInternalEvent{}, false
	}
	event := e.internalEvents[0]
	e.internalEvents = e.internalEvents[1:]
	return event, true
}

func (e *Engine) setPendingGateTrigger(actorID string, trigger gateTrigger) {
	e.triggerMu.Lock()
	e.pendingGateTriggers[actorID] = trigger
	e.triggerMu.Unlock()
}

func (e *Engine) cacheExpectedSnapshots(downstreamID, operationID string, snapshots map[string]map[string]replay.GateSnapshot) {
	if strings.TrimSpace(downstreamID) == "" || strings.TrimSpace(operationID) == "" || len(snapshots) == 0 {
		return
	}
	key := expectedSnapshotKey{downstreamID: downstreamID, operationID: operationID}
	e.expectedMu.Lock()
	if _, exists := e.expectedSnapshots[key]; !exists && len(e.expectedSnapshots) >= maxExpectedSnapshotEntries {
		clear(e.expectedSnapshots)
	}
	e.expectedSnapshots[key] = snapshots
	e.expectedMu.Unlock()
}

func (e *Engine) expectedSnapshotsFor(downstreamID, operationID string) map[string]map[string]replay.GateSnapshot {
	if strings.TrimSpace(downstreamID) == "" || strings.TrimSpace(operationID) == "" {
		return nil
	}
	key := expectedSnapshotKey{downstreamID: downstreamID, operationID: operationID}
	e.expectedMu.Lock()
	defer e.expectedMu.Unlock()
	return e.expectedSnapshots[key]
}

func (e *Engine) takePendingGateTrigger(actorID string) (gateTrigger, bool) {
	e.triggerMu.Lock()
	defer e.triggerMu.Unlock()
	trigger, ok := e.pendingGateTriggers[actorID]
	if ok {
		delete(e.pendingGateTriggers, actorID)
	}
	return trigger, ok
}

func (e *Engine) detachUnit(unitID string) (*loadedUnit, []string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	unit := e.units[unitID]
	if unit == nil {
		return nil, nil, false
	}
	unit.fenced.Store(true)
	unit.admitted.Store(false)
	delete(e.units, unitID)
	collectorIDs := slices.Clone(unit.collectorIDs)
	unit.collectorIDs = nil
	return unit, collectorIDs, e.bg.admit()
}

func (e *Engine) retireUnitFromIngest(ctx context.Context, unitID, reason string) error {
	releaseLife, err := e.acquireUnitLifecycle(ctx, unitID)
	if err != nil {
		return err
	}
	unit, collectorIDs, admitted := e.detachUnit(unitID)
	releaseLife()
	if unit == nil {
		return nil
	}
	detachCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	errs := e.retireLoadedUnit(detachCtx, unit, reason)
	if len(collectorIDs) == 0 {
		if admitted {
			e.bg.done()
		}
		return errors.Join(errs...)
	}
	stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	stopCollectors := func() {
		defer stopCancel()
		for _, collectorID := range collectorIDs {
			_ = e.cfg.Collectors.Stop(stopCtx, collectorID)
		}
	}
	if admitted {
		go func() {
			defer e.bg.done()
			stopCollectors()
		}()
	} else {
		go stopCollectors()
	}
	return errors.Join(errs...)
}

func (e *Engine) retireLoadedUnit(ctx context.Context, unit *loadedUnit, reason string) []error {
	var errs []error
	errs = append(errs, e.revokeUnitActors(ctx, unit)...)
	if err := e.cfg.Store.ArchiveUnit(ctx, unit.unitID, reason, e.now().UTC()); err != nil {
		errs = append(errs, fmt.Errorf("engine: archive unit %q: %w", unit.unitID, err))
	}
	if e.cfg.OnUnitRetired != nil {
		if err := e.cfg.OnUnitRetired(ctx, unit.unitID, reason); err != nil {
			errs = append(errs, fmt.Errorf("engine: on unit retired %q: %w", unit.unitID, err))
		}
	}
	return errs
}

func (e *Engine) revokeUnitActors(ctx context.Context, unit *loadedUnit) []error {
	var errs []error
	errs = append(errs, e.revokeUnitNeurons(ctx, unit)...)
	revokeEpoch := unit.record.AuthzEpoch + 1
	if revokeEpoch <= 1 {
		revokeEpoch = 2
	}
	timeoutIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	if err != nil {
		return []error{err}
	}
	for _, actorID := range timeoutIDs {
		unitID, addr, key, ok := decodeActorID(actorID)
		if !ok || unitID != unit.unitID {
			continue
		}
		actor, actorErr := e.getTimeoutActor(unit, addr, key)
		if actorErr != nil {
			errs = append(errs, actorErr)
			continue
		}
		if _, revokeErr := actor.Revoke(ctx, actors.TimeoutRevokeReq{AuthzEpoch: revokeEpoch}); revokeErr != nil && !errors.Is(revokeErr, actorrt.ErrPreconditionFailed) {
			errs = append(errs, revokeErr)
		}
		if cancelErr := e.scheduler.Cancel(ctx, "timeout", actorID, actors.TimeoutDueReminder); cancelErr != nil {
			errs = append(errs, cancelErr)
		}
	}
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		return append(errs, err)
	}
	for _, actorID := range reflexIDs {
		unitID, addr, key, ok := decodeActorID(actorID)
		if !ok || unitID != unit.unitID {
			continue
		}
		actor, actorErr := e.getReflexActor(unit, addr, key)
		if actorErr != nil {
			errs = append(errs, actorErr)
			continue
		}
		if _, revokeErr := actor.OnRevoke(ctx, actors.ReflexRevokeReq{AuthzEpoch: revokeEpoch}); revokeErr != nil && !errors.Is(revokeErr, actorrt.ErrPreconditionFailed) {
			errs = append(errs, revokeErr)
		}
		if cancelErr := e.scheduler.Cancel(ctx, "reflex", actorID, actors.ReflexRetryReminder); cancelErr != nil {
			errs = append(errs, cancelErr)
		}
	}
	return errs
}

func (e *Engine) activeUnitsSnapshot() []*loadedUnit {
	e.mu.Lock()
	defer e.mu.Unlock()
	units := make([]*loadedUnit, 0, len(e.units))
	for _, unit := range e.units {
		units = append(units, unit)
	}
	slices.SortFunc(units, func(a, b *loadedUnit) int {
		return strings.Compare(a.unitID, b.unitID)
	})
	return units
}

func (e *Engine) getUnit(unitID string) *loadedUnit {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.units[unitID]
}

func (e *Engine) getGateActor(unit *loadedUnit, gateAddr, key string) (*gategen.GateActor, error) {
	actorID := unit.actorID(gateAddr, key)
	e.actorsMu.Lock()
	existing := e.gateActors[actorID]
	e.actorsMu.Unlock()
	if existing != nil {
		return existing, nil
	}
	state, err := e.cfg.Store.StateManager("gate", actorID)
	if err != nil {
		return nil, err
	}
	cfg := gategen.GateActorConfig{
		State:     state,
		Publisher: e.pub,
		Reminders: e.scheduler,
		Domain:    gategen.GateDomainAdapter{State: state},
	}
	if unit.eval != nil {
		cfg.Domain = gategen.GateDomainAdapter{
			State: state,
			Derived: func(slots map[string]gatedomain.SlotState) gatedomain.DerivedResult {
				baseCtx := replay.EvalContext{
					SelfKey:   key,
					BoundGate: gateAddr,
					Gates:     unit.copyGateSnapshots(),
				}
				return unit.eval.BuildGateDerivedFunc(gateAddr, baseCtx, nil)(slots)
			},
		}
	}
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	cfg.AuthzEpoch = func(gategen.GateControl) uint64 { return e.currentUnitAuthzEpoch(unit.unitID, epoch) }
	actor := gategen.NewGateActor(actorID, cfg)
	e.actorsMu.Lock()
	if current := e.gateActors[actorID]; current != nil {
		e.actorsMu.Unlock()
		return current, nil
	}
	e.gateActors[actorID] = actor
	e.actorsMu.Unlock()
	return actor, nil
}

func (e *Engine) getTimeoutActor(unit *loadedUnit, timeoutAddr, key string) (*timeoutgen.TimeoutActor, error) {
	actorID := unit.actorID(timeoutAddr, key)
	e.actorsMu.Lock()
	existing := e.timeoutActors[actorID]
	e.actorsMu.Unlock()
	if existing != nil {
		return existing, nil
	}
	state, err := e.cfg.Store.StateManager("timeout", actorID)
	if err != nil {
		return nil, err
	}
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	actor := timeoutgen.NewTimeoutActor(actorID, timeoutgen.TimeoutActorConfig{
		State:      state,
		Publisher:  e.pub,
		Reminders:  e.scheduler,
		Domain:     timeoutgen.TimeoutDomainAdapter{State: state},
		AuthzEpoch: func(timeoutgen.TimeoutControl) uint64 { return e.currentUnitAuthzEpoch(unit.unitID, epoch) },
	})
	e.actorsMu.Lock()
	if current := e.timeoutActors[actorID]; current != nil {
		e.actorsMu.Unlock()
		return current, nil
	}
	e.timeoutActors[actorID] = actor
	e.actorsMu.Unlock()
	return actor, nil
}

func (e *Engine) getReflexActor(unit *loadedUnit, reflexAddr, key string) (*reflexgen.ReflexActor, error) {
	actorID := encodeActorID(unit.unitID, reflexAddr, key)
	e.actorsMu.Lock()
	existing := e.reflexActors[actorID]
	e.actorsMu.Unlock()
	if existing != nil {
		return existing, nil
	}
	state, err := e.cfg.Store.StateManager("reflex", actorID)
	if err != nil {
		return nil, err
	}
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	runner := &epochFencedRunner{engine: e, unitID: unit.unitID, next: e.cfg.Runner}
	effects := (&reflexgen.ReflexEffectsAdapter{State: state, Runner: runner}).ActorEffects()
	actor := reflexgen.NewReflexActor(actorID, reflexgen.ReflexActorConfig{
		State:      state,
		Publisher:  e.pub,
		Reminders:  e.scheduler,
		Domain:     reflexgen.ReflexDomainAdapter{State: state, LogicalNow: e.now},
		Effects:    effects,
		AuthzEpoch: func(reflexgen.ReflexControl) uint64 { return e.currentUnitAuthzEpoch(unit.unitID, epoch) },
	})
	e.actorsMu.Lock()
	if current := e.reflexActors[actorID]; current != nil {
		e.actorsMu.Unlock()
		return current, nil
	}
	e.reflexActors[actorID] = actor
	e.actorsMu.Unlock()
	return actor, nil
}

func (e *Engine) invokeRealActor(ctx context.Context, actorType, actorID, method string, payload []byte) ([]byte, error) {
	unitID, addr, key, incarnation, ok := decodeActorIDWithInc(actorID)
	if !ok {
		return nil, fmt.Errorf("engine: invalid actor ID %q", actorID)
	}
	unit := e.getUnit(unitID)
	if unit == nil {
		if method != relay.AckOutboxMethod {
			return nil, actorrt.ErrPreconditionFailed
		}
		return nil, nil
	}
	if actorType == "gate" || actorType == "timeout" || actorType == "neuron" {
		if incarnation != unit.incarnation {
			if method == relay.AckOutboxMethod {
				return nil, nil
			}
			return nil, actorrt.ErrPreconditionFailed
		}
	}
	if method != relay.AckOutboxMethod && (actorType == "gate" && unit.gateByAddr[addr].Address == "" || actorType == "timeout" && unit.timeoutByAddr[addr].Address == "" || actorType == "reflex" && unit.reflexByAddr[addr].Address == "" || actorType == "neuron" && unit.neuronByAddr[addr].Address == "") {
		return nil, actorrt.ErrPreconditionFailed
	}
	switch actorType {
	case "gate":
		actor, err := e.getGateActor(unit, addr, key)
		if err != nil {
			return nil, err
		}
		return actor.Invoke(ctx, method, payload)
	case "timeout":
		actor, err := e.getTimeoutActor(unit, addr, key)
		if err != nil {
			return nil, err
		}
		return actor.Invoke(ctx, method, payload)
	case "reflex":
		actor, err := e.getReflexActor(unit, addr, key)
		if err != nil {
			return nil, err
		}
		return actor.Invoke(ctx, method, payload)
	case "neuron":
		actor, err := e.getNeuronActor(unit, addr, key)
		if err != nil {
			return nil, err
		}
		return actor.Invoke(ctx, method, payload)
	default:
		return nil, fmt.Errorf("engine: unknown actor type %q", actorType)
	}
}

func (e *Engine) readGateState(ctx context.Context, actorID string) (gatedomain.GateState, error) {
	stateManager, err := e.cfg.Store.StateManager("gate", actorID)
	if err != nil {
		return gatedomain.GateState{}, err
	}
	var state gatedomain.GateState
	err = stateManager.Get(ctx, gategen.KeyGateDomainState, &state)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return gatedomain.GateState{}, nil
	}
	if err != nil {
		return gatedomain.GateState{}, err
	}
	return state, nil
}

func (e *Engine) readTimeoutState(ctx context.Context, actorID string) (timeoutdomain.TimeoutState, error) {
	stateManager, err := e.cfg.Store.StateManager("timeout", actorID)
	if err != nil {
		return timeoutdomain.TimeoutState{}, err
	}
	var state timeoutdomain.TimeoutState
	err = stateManager.Get(ctx, timeoutgen.KeyTimeoutDomainState, &state)
	if err != nil {
		return timeoutdomain.TimeoutState{}, err
	}
	return state, nil
}

func (e *Engine) readPersistedReflex(ctx context.Context, actorID string) (reflexgen.PersistedReflexDomain, error) {
	stateManager, err := e.cfg.Store.StateManager("reflex", actorID)
	if err != nil {
		return reflexgen.PersistedReflexDomain{}, err
	}
	var persisted reflexgen.PersistedReflexDomain
	if err := stateManager.Get(ctx, reflexgen.KeyReflexDomainState, &persisted); err != nil {
		return reflexgen.PersistedReflexDomain{}, err
	}
	return persisted, nil
}

func (e *Engine) bindReflexOperation(unit *loadedUnit, persisted reflexgen.PersistedReflexDomain, node lang.PlanExternalNode) error {
	binder, ok := e.cfg.Runner.(OperationBinder)
	if !ok {
		return nil
	}
	operationID := persisted.State.OperationID
	if strings.TrimSpace(operationID) == "" {
		return nil
	}
	provider := persisted.ActionSpec.Provider
	if strings.TrimSpace(provider) == "" {
		provider = unit.providerName(node.Provider)
	}
	actionType := persisted.ActionSpec.ActionType
	if strings.TrimSpace(actionType) == "" {
		actionType = node.TypeName
	}
	return binder.BindOperation(operationID, provider, actionType)
}

func (e *Engine) hydrateGateSnapshots(ctx context.Context, unit *loadedUnit) error {
	actorIDs, err := e.cfg.Store.ListActors(ctx, "gate")
	if err != nil {
		return err
	}
	for _, actorID := range actorIDs {
		unitID, gateAddr, key, ok := decodeActorID(actorID)
		if !ok || unitID != unit.unitID {
			continue
		}
		if actorIDIncarnation(actorID) != unit.incarnation {
			continue
		}
		if _, exists := unit.gateByAddr[gateAddr]; !exists {
			continue
		}
		state, stateErr := e.readGateState(ctx, actorID)
		if stateErr != nil {
			return stateErr
		}
		unit.setGateSnapshot(gateAddr, key, snapshotFromGateState(state, gatedomain.ApplyResult{}))
	}
	return nil
}

func (e *Engine) refreshGateSnapshot(ctx context.Context, unit *loadedUnit, gateAddr, key string, result gatedomain.ApplyResult) error {
	actorID := unit.actorID(gateAddr, key)
	state, err := e.readGateState(ctx, actorID)
	if err != nil {
		return err
	}
	unit.setGateSnapshot(gateAddr, key, snapshotFromGateState(state, result))
	return nil
}

func newLoadedUnit(unitID, sourcePath string, plan *lang.CompiledPlan, evaluator *replay.ExprEvaluator, record store.UnitRecord) *loadedUnit {
	unit := &loadedUnit{
		unitID:         unitID,
		sourcePath:     sourcePath,
		plan:           plan,
		eval:           evaluator,
		record:         record,
		gateByAddr:     make(map[string]lang.PlanGateNode, len(plan.Gates)),
		timeoutByAddr:  make(map[string]lang.PlanTimeoutNode, len(plan.Timeouts)),
		neuronByAddr:   make(map[string]lang.PlanNeuronNode, len(plan.Neurons)),
		reflexByAddr:   make(map[string]lang.PlanExternalNode, len(plan.Reflexes)),
		reflexByRising: make(map[string][]lang.PlanExternalNode),
		reflexByTimer:  make(map[string][]lang.PlanExternalNode),
		taskByRising:   make(map[string][]lang.PlanExternalNode),
		timeoutGate:    make(map[string]string),
		gateSnapshots:  make(map[string]map[string]replay.GateSnapshot),
	}
	for _, gateNode := range plan.Gates {
		unit.gateByAddr[gateNode.Address] = gateNode
	}
	for _, timeoutNode := range plan.Timeouts {
		unit.timeoutByAddr[timeoutNode.Address] = timeoutNode
		for gateAddr := range unit.gateByAddr {
			if strings.Contains(normalizeExpr(timeoutNode.WhileExpr), normalizeExpr(gateAddr)) {
				unit.timeoutGate[timeoutNode.Address] = gateAddr
				break
			}
		}
	}
	for _, neuronNode := range plan.Neurons {
		unit.neuronByAddr[neuronNode.Address] = neuronNode
	}
	for _, reflexNode := range plan.Reflexes {
		unit.reflexByAddr[reflexNode.Address] = reflexNode
		normalized := canonicalEventExpr(reflexNode.OnExpr)
		if gateAddr, pin, ok := parseRisingExpr(reflexNode.OnExpr); ok {
			key := risingEventKey(gateAddr, pin)
			unit.reflexByRising[key] = append(unit.reflexByRising[key], reflexNode)
		}
		for _, timeoutNode := range plan.Timeouts {
			if normalized == canonicalEventExpr(timeoutNode.Address+".expired") {
				unit.reflexByTimer[timeoutNode.Address] = append(unit.reflexByTimer[timeoutNode.Address], reflexNode)
			}
		}
	}
	for _, taskNode := range plan.Tasks {
		if gateAddr, pin, ok := parseRisingExpr(taskNode.OnExpr); ok {
			key := risingEventKey(gateAddr, pin)
			unit.taskByRising[key] = append(unit.taskByRising[key], taskNode)
		}
	}
	unit.setLifecycleStatus(record.Status)
	return unit
}

func (u *loadedUnit) copyGateSnapshots() map[string]map[string]replay.GateSnapshot {
	u.snapshotsMu.RLock()
	defer u.snapshotsMu.RUnlock()
	out := make(map[string]map[string]replay.GateSnapshot, len(u.gateSnapshots))
	for addr, byKey := range u.gateSnapshots {
		inner := make(map[string]replay.GateSnapshot, len(byKey))
		for key, snapshot := range byKey {
			inner[key] = cloneGateSnapshot(snapshot)
		}
		out[addr] = inner
	}
	return out
}

func (u *loadedUnit) setGateSnapshot(gateAddr, key string, snapshot replay.GateSnapshot) {
	u.snapshotsMu.Lock()
	if u.gateSnapshots[gateAddr] == nil {
		u.gateSnapshots[gateAddr] = make(map[string]replay.GateSnapshot)
	}
	u.gateSnapshots[gateAddr][key] = snapshot
	u.snapshotsMu.Unlock()
}

func (u *loadedUnit) providerName(address string) string {
	for _, provider := range u.plan.Providers {
		if provider.Address == address && strings.TrimSpace(provider.Name) != "" {
			return provider.Name
		}
	}
	name := strings.TrimPrefix(address, "provider.")
	if idx := strings.IndexByte(name, '.'); idx > 0 {
		name = name[:idx]
	}
	return name
}

func cloneGateSnapshot(snapshot replay.GateSnapshot) replay.GateSnapshot {
	out := replay.GateSnapshot{
		Slots:    cloneGateSlots(snapshot.Slots),
		Pins:     maps.Clone(snapshot.Pins),
		Conflict: snapshot.Conflict,
	}
	if snapshot.Rising != nil {
		out.Rising = maps.Clone(snapshot.Rising)
	}
	if snapshot.Falling != nil {
		out.Falling = maps.Clone(snapshot.Falling)
	}
	if snapshot.Changed != nil {
		out.Changed = maps.Clone(snapshot.Changed)
	}
	return out
}

func snapshotFromGateState(state gatedomain.GateState, result gatedomain.ApplyResult) replay.GateSnapshot {
	snapshot := replay.GateSnapshot{
		Slots:    cloneGateSlots(state.Slots),
		Pins:     maps.Clone(state.Pins),
		Conflict: state.Conflict,
	}
	if snapshot.Pins == nil {
		snapshot.Pins = make(map[string]gatedomain.TriBool)
	}
	if len(result.Rising) > 0 {
		snapshot.Rising = sliceToSet(result.Rising)
	}
	if len(result.Falling) > 0 {
		snapshot.Falling = sliceToSet(result.Falling)
	}
	if len(result.Changed) > 0 {
		snapshot.Changed = sliceToSet(result.Changed)
	}
	return snapshot
}

func cloneGateSlots(slots map[string]gatedomain.SlotState) map[string]gatedomain.SlotState {
	out := make(map[string]gatedomain.SlotState, len(slots))
	for name, slot := range slots {
		out[name] = slot.Clone()
	}
	return out
}

func sliceToSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func truePins(pins map[string]gatedomain.TriBool) []string {
	out := make([]string, 0, len(pins))
	for name, value := range pins {
		if value == gatedomain.TriTrue {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func buildEventMap(ev protocol.EventEnvelope) map[string]any {
	eventMap := map[string]any{}
	if len(ev.Payload) > 0 {
		_ = json.Unmarshal(ev.Payload, &eventMap)
		if eventMap == nil {
			eventMap = map[string]any{}
		}
	}
	eventMap["event_id"] = ev.EventID
	eventMap["signal_type"] = ev.SignalType
	eventMap["signal_name"] = ev.SignalName
	eventMap["resource_key"] = ev.ResourceKey
	if !ev.ObservedAt.IsZero() {
		eventMap["observed_at"] = ev.ObservedAt.UTC().Format(time.RFC3339Nano)
	}
	if ev.OccurredAt != nil {
		eventMap["occurred_at"] = ev.OccurredAt.UTC().Format(time.RFC3339Nano)
	}
	return eventMap
}

func normalizeExpr(expr string) string {
	return strings.Join(strings.Fields(expr), "")
}

func canonicalEventExpr(expr string) string {
	src := []byte(expr)
	parsed, diags := hclsyntax.ParseExpression(src, "event", hcl.InitialPos)
	if diags.HasErrors() {
		return normalizeExpr(expr)
	}
	for {
		paren, ok := parsed.(*hclsyntax.ParenthesesExpr)
		if !ok {
			break
		}
		parsed = paren.Expression
	}
	rng := parsed.Range()
	if rng.Start.Byte >= 0 && rng.End.Byte >= rng.Start.Byte && rng.End.Byte <= len(src) {
		return normalizeExpr(string(src[rng.Start.Byte:rng.End.Byte]))
	}
	return normalizeExpr(expr)
}

func risingEventKey(gateAddr, pin string) string {
	return canonicalEventExpr("rising(" + gateAddr + "." + pin + ")")
}

func eventMatchesOn(expr string, ev protocol.EventEnvelope) bool {
	normalized := canonicalEventExpr(expr)
	if normalized == "" {
		return false
	}
	if ev.SignalType == "reflex" && normalized == normalizeExpr(ev.SignalName) {
		return true
	}
	if ev.SignalType == "judge" && normalized == normalizeExpr(ev.SignalName) {
		return true
	}
	if ev.SignalType == "neuron" && normalized == normalizeExpr(ev.SignalName) {
		return true
	}
	if ev.SignalType == "task" && normalized == normalizeExpr(ev.SignalName) {
		return true
	}
	if ev.SignalType == "timeout" && normalized == normalizeExpr(ev.SignalName) {
		return true
	}
	return normalized == normalizeExpr("signal."+ev.SignalType+"."+ev.SignalName)
}

func parseRisingExpr(expr string) (string, string, bool) {
	normalized := canonicalEventExpr(expr)
	if !strings.HasPrefix(normalized, "rising(") || !strings.HasSuffix(normalized, ")") {
		return "", "", false
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(normalized, "rising("), ")")
	inner = canonicalEventExpr(inner)
	idx := strings.LastIndex(inner, ".")
	if idx <= 0 || idx == len(inner)-1 {
		return "", "", false
	}
	return inner[:idx], inner[idx+1:], true
}

func encodeActorID(unitID, addr, key string) string {
	return fmt.Sprintf("%d:%s|%d:%s|%s", len(unitID), unitID, len(addr), addr, key)
}

func decodeActorID(actorID string) (string, string, string, bool) {
	unitLen, rest, ok := parseLengthPrefix(actorID)
	if !ok || len(rest) < unitLen+1 || rest[unitLen] != '|' {
		return "", "", "", false
	}
	unitID := rest[:unitLen]
	rest = rest[unitLen+1:]
	if strings.HasPrefix(rest, "v") {
		if next := strings.IndexByte(rest, '|'); next > 1 {
			if _, err := strconv.ParseUint(rest[1:next], 10, 64); err == nil {
				rest = rest[next+1:]
			}
		}
	}
	addrLen, rest, ok := parseLengthPrefix(rest)
	if !ok || len(rest) < addrLen+1 || rest[addrLen] != '|' {
		return "", "", "", false
	}
	addr := rest[:addrLen]
	key := rest[addrLen+1:]
	return unitID, addr, key, true
}

func parseLengthPrefix(value string) (int, string, bool) {
	colon := strings.IndexByte(value, ':')
	if colon <= 0 {
		return 0, "", false
	}
	length, err := strconv.Atoi(value[:colon])
	if err != nil || length < 0 {
		return 0, "", false
	}
	return length, value[colon+1:], true
}

func sourceActorFromPayload(payload []byte) (string, string, string, error) {
	var fields struct {
		SourceActorType string `json:"source_actor_type"`
		SourceActorID   string `json:"source_actor_id"`
		OperationID     string `json:"operation_id"`
	}
	if err := json.Unmarshal(payload, &fields); err != nil {
		return "", "", "", err
	}
	return fields.SourceActorType, fields.SourceActorID, fields.OperationID, nil
}

func injectOutboxFields(payload []byte, env protocol.OutboxEnvelope) ([]byte, error) {
	fields := map[string]any{}
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) > 0 {
		if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
			return nil, errors.New("engine: outbox payload must be a JSON object")
		}
	}
	fields["source_actor_id"] = env.SourceActorID
	fields["source_actor_type"] = env.SourceActorType
	fields["boundary"] = string(env.Boundary)
	fields["operation_id"] = env.OperationID
	fields["authz_epoch"] = env.AuthzEpoch
	return json.Marshal(fields)
}

func (p *routingPublisher) PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error {
	if env.SourceActorType == "gate" || env.SourceActorType == "timeout" || env.SourceActorType == "neuron" {
		p.mu.Lock()
		p.deferred = append(p.deferred, env)
		p.mu.Unlock()
		return nil
	}
	return p.engine.publishOutboxNow(ctx, env)
}

func (p *routingPublisher) PublishWake(ctx context.Context, env protocol.WakeEnvelope) error {
	return p.engine.publishWake(ctx, env)
}

func (p *routingPublisher) flushDeferred(ctx context.Context) error {
	p.mu.Lock()
	pending := p.deferred
	p.deferred = nil
	p.mu.Unlock()
	var errs []error
	for _, env := range pending {
		if err := p.engine.publishOutboxNow(ctx, env); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) publishOutboxNow(ctx context.Context, env protocol.OutboxEnvelope) error {
	cloned := env
	payload, err := injectOutboxFields(env.Payload, env)
	if err != nil {
		return err
	}
	cloned.Payload = payload
	key := outboxKey{actorType: env.SourceActorType, actorID: env.SourceActorID, seq: env.Seq}
	e.pub.mu.Lock()
	if _, exists := e.pub.published[key]; exists {
		e.pub.mu.Unlock()
		return nil
	}
	e.pub.published[key] = struct{}{}
	e.pub.mu.Unlock()
	if e.outboxPublishHook != nil {
		if err := e.outboxPublishHook(ctx, cloned); err != nil {
			e.pub.mu.Lock()
			delete(e.pub.published, key)
			e.pub.mu.Unlock()
			return err
		}
	}
	e.barrier.add()
	if err := e.bus.PublishOutbox(ctx, cloned); err != nil {
		e.pub.mu.Lock()
		delete(e.pub.published, key)
		e.pub.mu.Unlock()
		e.barrier.done()
		return err
	}
	return nil
}

func (e *Engine) publishWake(ctx context.Context, env protocol.WakeEnvelope) error {
	if err := env.Validate(); err != nil {
		return err
	}
	seq := e.nextWakeSeq.Add(1)
	authzEpoch := env.AuthzEpoch
	if authzEpoch == 0 {
		authzEpoch = 1
	}
	outbox := protocol.OutboxEnvelope{
		Seq:             seq,
		Boundary:        protocol.BoundaryActorToSelf,
		SourceActorType: engineWakeActorType,
		SourceActorID:   engineWakeActorID,
		TargetActorType: env.TargetActorType,
		TargetActorID:   env.TargetActorID,
		TargetMethod:    env.TargetMethod,
		OperationID:     fmt.Sprintf("wake:%d:%s:%s:%s", seq, env.TargetActorType, env.TargetActorID, env.TargetMethod),
		AuthzEpoch:      authzEpoch,
		Payload:         []byte("{}"),
	}
	return e.publishOutboxNow(ctx, outbox)
}

func (e *Engine) releasePublished(actorType, actorID string, seq uint64) bool {
	key := outboxKey{actorType: actorType, actorID: actorID, seq: seq}
	e.pub.mu.Lock()
	defer e.pub.mu.Unlock()
	if _, exists := e.pub.published[key]; !exists {
		return false
	}
	delete(e.pub.published, key)
	return true
}

func (i *engineInvoker) InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error) {
	engine := i.engine
	if method == relay.AckOutboxMethod {
		return engine.handleAckOutbox(ctx, actorType, actorID, jsonPayload)
	}
	if actorType == "gate" && actorID == "downstream" && method == "ApplyEvent" {
		if err := engine.handleReflexDownstream(ctx, jsonPayload); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if actorType == "reflex" && method == "EvaluateAndDispatch" {
		sourceType, sourceID, operationID, err := sourceActorFromPayload(jsonPayload)
		if err == nil && sourceType != "" {
			switch sourceType {
			case "gate":
				return nil, engine.handleGateTrigger(ctx, sourceID, operationID)
			case "timeout":
				return nil, engine.handleTimeoutTrigger(ctx, sourceID, operationID)
			case "neuron":
				return nil, engine.handleNeuronTrigger(ctx, actorID, sourceID, operationID)
			}
		}
	}
	if method == "RunStep" || method == "RearmRepeat" {
		_, err := engine.invokeRealActor(ctx, actorType, actorID, method, jsonPayload)
		if errors.Is(err, actorrt.ErrPreconditionFailed) {
			return nil, nil
		}
		return nil, err
	}
	return engine.invokeRealActor(ctx, actorType, actorID, method, jsonPayload)
}

func (e *Engine) handleAckOutbox(ctx context.Context, actorType, actorID string, jsonPayload []byte) ([]byte, error) {
	var req relay.AckOutboxRequest
	if err := json.Unmarshal(jsonPayload, &req); err != nil {
		return nil, err
	}
	if e.ackOutboxHook != nil {
		if err := e.ackOutboxHook(ctx, actorType, actorID, req); err != nil {
			return nil, err
		}
	}
	var (
		result    []byte
		invokeErr error
	)
	if actorType != engineWakeActorType {
		result, invokeErr = e.invokeRealActor(ctx, actorType, actorID, relay.AckOutboxMethod, jsonPayload)
	}
	if invokeErr == nil && (actorType == "gate" || actorType == "timeout" || actorType == "neuron") {
		invokeErr = e.pub.flushDeferred(ctx)
	}
	if e.releasePublished(actorType, actorID, req.Seq) {
		e.barrier.done()
	}
	return result, invokeErr
}
