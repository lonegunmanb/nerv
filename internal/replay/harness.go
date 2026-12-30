package replay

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
	"time"
	"unicode"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

var ErrMaxDrainStepsExceeded = errors.New("replay: max drain steps exceeded")

type UnitStatus string

const (
	UnitActive   UnitStatus = "ACTIVE"
	UnitResolved UnitStatus = "RESOLVED"
)

type ReplayConfig struct {
	Plan          *lang.CompiledPlan
	Runner        spi.ActionRunner
	Blobs         spi.BlobStore
	AuthzEpoch    uint64
	StartAt       time.Time
	MaxDrainSteps int
}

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

type ReplayHarness struct {
	cfg ReplayConfig
}

func NewReplayHarness(cfg ReplayConfig) (*ReplayHarness, error) {
	if cfg.Plan == nil {
		return nil, errors.New("replay: compiled plan must not be nil")
	}
	if cfg.Runner == nil {
		cfg.Runner = NewFakeActionRunner()
	}
	if cfg.AuthzEpoch == 0 {
		cfg.AuthzEpoch = 1
	}
	if cfg.MaxDrainSteps == 0 {
		cfg.MaxDrainSteps = 10000
	}
	if cfg.MaxDrainSteps < 0 {
		return nil, errors.New("replay: max drain steps must not be negative")
	}
	return &ReplayHarness{cfg: cfg}, nil
}

func (h *ReplayHarness) Run(ctx context.Context, records []StreamRecord) (ReplayReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	run, err := newReplayRun(h.cfg)
	if err != nil {
		return emptyReplayReport(h.cfg.Plan), err
	}
	execErr := run.execute(ctx, records)
	run.close()
	report := run.buildReport(context.WithoutCancel(ctx))
	if execErr != nil {
		return report, execErr
	}
	return report, nil
}

func emptyReplayReport(plan *lang.CompiledPlan) ReplayReport {
	revision := ""
	if plan != nil {
		revision = plan.PlanRevision
	}
	return ReplayReport{
		PlanRevision:  revision,
		UnitStatus:    UnitActive,
		GateStates:    map[string]map[string]gatedomain.GateState{},
		TimeoutPhases: map[string]map[string]timeoutdomain.TimeoutPhase{},
		ReflexPhases:  map[string]map[string]reflexdomain.ReflexPhase{},
		Actions:       []RecordedAction{},
		Warnings:      []string{},
	}
}

type replayRun struct {
	cfg            ReplayConfig
	eval           *ExprEvaluator
	runner         *recordingRunner
	gates          []lang.PlanGateNode
	timeouts       []lang.PlanTimeoutNode
	reflexes       []lang.PlanExternalNode
	reflexByAddr   map[string]lang.PlanExternalNode
	reflexByOn     map[string][]lang.PlanExternalNode
	reflexBounds   map[string]string
	timeoutGates   map[string]string
	gateRoutes     map[string][]gateRoute
	gateDefs       map[string]*compiledGate
	providers      map[string]string
	retireBySrc    map[string][]int
	gateNames      []string
	gateAddrByName map[string]string
	gateMergeNames map[string][]string
	mergeOnSlots   map[gateMergeKey][][]string
	needs          *replayPlanNeeds
	barrier        *inflightBarrier
	sched          *logicalReminderScheduler
	gateH          *actorrt.MemHarness[*gategen.GateActor]
	timeoutH       *actorrt.MemHarness[*timeoutgen.TimeoutActor]
	reflexH        *actorrt.MemHarness[*reflexgen.ReflexActor]
	pub            *routingPublisher
	bus            *relay.InMemoryBus
	invoker        relay.ActorInvoker

	mu              sync.Mutex
	logicalNow      time.Time
	unitStatus      UnitStatus
	retireReason    string
	authzEpoch      uint64
	eventsProcessed int
	ticksProcessed  int
	drainSteps      int

	gateSnapshots    map[string]map[string]GateSnapshot
	gateStates       map[string]map[string]gatedomain.GateState
	gateCapture      *gateStateCapture
	gateCtyMu        sync.Mutex
	gateCtyCache     map[gateInstanceKey]cty.Value
	gateAllCtyCache  map[string]cty.Value
	gateSlotCtyCache map[gateSlotCtyKey]cachedSlotCty
	gateVarsCache    map[gateVarsKey]cty.Value
	gateStateVersion uint64
	hclPool          sync.Pool
	evalCtyMu        sync.Mutex
	selfCtyCache     map[selfCtyKey]cty.Value
	onCtySingleCache map[string]cty.Value
	gateActors       map[string]*gateActorMeta
	timeoutActors    map[string]*timeoutActorMeta
	timeoutPhases    map[string]timeoutdomain.TimeoutPhase
	reflexActors     map[string]*reflexActorMeta
	reflexOrder      []string
	pending          map[string]*pendingDispatch
	seenOperations   map[string]struct{}
	risingCounts     map[gatePinKey]uint64
	publishedOutbox  map[outboxKey]struct{}
	internalEvents   []*protocol.EventEnvelope
	wakeWaiters      map[wakeWaitKey]chan struct{}
	outboxMu         sync.Mutex
	deferredOutbox   []protocol.OutboxEnvelope
	warnings         []string
	routeOnSlot      map[string]map[string]any
	routeByKey       map[string][]string
	routeKeys        []string
	closed           bool
}

type gateActorMeta struct {
	addr string
	key  string
}

type gateStateCapture struct {
	actorID  string
	slots    map[string]gatedomain.SlotState
	derived  gatedomain.DerivedResult
	captured bool
}

type gateRoute struct {
	gateAddr     string
	gate         *compiledGate
	slots        []routeSlot
	gateObsNeeds varNeeds
}

type routeSlot struct {
	name        string
	compiled    compiledGateOnSlot
	hasCompiled bool
	keyNeeds    varNeeds
	whenNeeds   varNeeds
}

type compiledReplayPlan struct {
	eval           *ExprEvaluator
	gates          []lang.PlanGateNode
	timeouts       []lang.PlanTimeoutNode
	reflexes       []lang.PlanExternalNode
	reflexByAddr   map[string]lang.PlanExternalNode
	reflexByOn     map[string][]lang.PlanExternalNode
	reflexBounds   map[string]string
	timeoutGates   map[string]string
	gateRoutes     map[string][]gateRoute
	gateDefs       map[string]*compiledGate
	providers      map[string]string
	retireBySrc    map[string][]int
	gateNames      []string
	gateAddrByName map[string]string
	gateMergeNames map[string][]string
	mergeOnSlots   map[gateMergeKey][][]string
	needs          *replayPlanNeeds
}

const replayPlanCacheLimit = 8

type replayPlanCache struct {
	mu      sync.Mutex
	entries map[*lang.CompiledPlan]*compiledReplayPlan
	order   []*lang.CompiledPlan
}

var compiledReplayPlans = replayPlanCache{entries: make(map[*lang.CompiledPlan]*compiledReplayPlan)}

type timeoutActorMeta struct {
	addr string
	key  string
}

type reflexActorMeta struct {
	addr        string
	key         string
	operationID string
}

type gatePinKey struct {
	gateAddr string
	pin      string
}

type gateInstanceKey struct {
	gateAddr string
	key      string
}

type gateVarsKey struct {
	boundGate string
	selfKey   string
	version   uint64
}

type selfCtyKey struct {
	selfKey   string
	boundGate string
}

type varNeeds uint8

const (
	needSelf varNeeds = 1 << iota
	needOn
	needGate
	needAll = needSelf | needOn | needGate
)

type gateSlotKey struct {
	gateAddr string
	slotName string
}

type gateSlotCtyKey struct {
	gateAddr string
	key      string
	slotName string
}

type cachedSlotCty struct {
	state gatedomain.SlotState
	val   cty.Value
}

type gateMergeKey struct {
	gateAddr string
	slotName string
}

type replayPlanNeeds struct {
	slotKey        map[gateSlotKey]varNeeds
	slotWhen       map[gateSlotKey]varNeeds
	gateObs        map[string]varNeeds
	gateDerived    map[string]varNeeds
	timeout        map[string]varNeeds
	reflexRequire  map[string]varNeeds
	reflexDispatch map[string]varNeeds
	retire         []varNeeds
}

type outboxKey struct {
	actorType string
	actorID   string
	seq       uint64
}

type wakeWaitKey struct {
	actorType string
	actorID   string
	method    string
}

type pendingDispatch struct {
	token       string
	sourceType  string
	gateAddr    string
	timeoutAddr string
	key         string
	eventMap    map[string]any
	candidates  []reflexTrigger
	snapshots   map[string]map[string]GateSnapshot
	routingDone chan struct{}
	routingOnce sync.Once
}

type reflexTrigger struct {
	reflexAddr      string
	key             string
	eventID         string
	edgeKey         string
	triggerSeq      uint64
	expectedDigests map[string]string
	eventMap        map[string]any
	eventVal        cty.Value
	boundGate       string
}

func newReplayRun(cfg ReplayConfig) (*replayRun, error) {
	compiled, err := getCompiledReplayPlan(cfg.Plan)
	if err != nil {
		return nil, err
	}
	recorder := &recordingRunner{inner: cfg.Runner}
	r := newReplayRunState(cfg, compiled, recorder)
	r.initActors()
	r.initBus()
	return r, nil
}

func newReplayRunState(cfg ReplayConfig, compiled *compiledReplayPlan, recorder *recordingRunner) *replayRun {
	return &replayRun{
		cfg:              cfg,
		eval:             compiled.eval,
		runner:           recorder,
		gates:            compiled.gates,
		timeouts:         compiled.timeouts,
		reflexes:         compiled.reflexes,
		reflexByAddr:     compiled.reflexByAddr,
		reflexByOn:       compiled.reflexByOn,
		reflexBounds:     compiled.reflexBounds,
		timeoutGates:     compiled.timeoutGates,
		gateRoutes:       compiled.gateRoutes,
		gateDefs:         compiled.gateDefs,
		providers:        compiled.providers,
		retireBySrc:      compiled.retireBySrc,
		gateNames:        compiled.gateNames,
		gateAddrByName:   compiled.gateAddrByName,
		gateMergeNames:   compiled.gateMergeNames,
		mergeOnSlots:     compiled.mergeOnSlots,
		needs:            compiled.needs,
		barrier:          newInflightBarrier(),
		logicalNow:       initialLogicalNow(cfg),
		unitStatus:       UnitActive,
		authzEpoch:       cfg.AuthzEpoch,
		gateSnapshots:    make(map[string]map[string]GateSnapshot, len(compiled.gates)),
		gateStates:       make(map[string]map[string]gatedomain.GateState, len(compiled.gates)),
		gateCtyCache:     make(map[gateInstanceKey]cty.Value),
		gateAllCtyCache:  make(map[string]cty.Value),
		gateSlotCtyCache: make(map[gateSlotCtyKey]cachedSlotCty),
		gateVarsCache:    make(map[gateVarsKey]cty.Value),
		selfCtyCache:     make(map[selfCtyKey]cty.Value),
		onCtySingleCache: make(map[string]cty.Value),
		gateActors:       make(map[string]*gateActorMeta, len(compiled.gates)),
		timeoutActors:    make(map[string]*timeoutActorMeta, len(compiled.timeouts)),
		timeoutPhases:    make(map[string]timeoutdomain.TimeoutPhase, len(compiled.timeouts)),
		reflexActors:     make(map[string]*reflexActorMeta, len(compiled.reflexes)),
		pending:          make(map[string]*pendingDispatch, len(compiled.gates)+len(compiled.timeouts)),
		seenOperations:   make(map[string]struct{}, len(compiled.reflexes)),
		risingCounts:     make(map[gatePinKey]uint64),
		publishedOutbox:  make(map[outboxKey]struct{}),
		wakeWaiters:      make(map[wakeWaitKey]chan struct{}),
		warnings:         make([]string, 0),
		routeOnSlot:      make(map[string]map[string]any, 4),
		routeByKey:       make(map[string][]string, 4),
	}
}

func (r *replayRun) initActors() {
	r.hclPool.New = newReplayHCLContext
	r.sched = &logicalReminderScheduler{run: r, entries: make(map[reminderKey]reminderEntry)}
	r.initGateHarness()
	r.initTimeoutHarness()
	r.initReflexHarness()
}

func (r *replayRun) initGateHarness() {
	r.gateH = actorrt.NewMemHarness(func(actorID string, sm *actorrt.MemStateManager) *gategen.GateActor {
		meta := r.gateActorMeta(actorID)
		gate := r.eval.findGate(meta.addr)
		derived := func(slots map[string]gatedomain.SlotState) gatedomain.DerivedResult {
			base := EvalContext{
				SelfKey:   meta.key,
				BoundGate: meta.addr,
				Gates:     r.snapshotGates(),
			}
			if gate == nil {
				return gatedomain.DerivedResult{Pins: map[string]gatedomain.TriBool{}, GCWhen: gatedomain.TriUnknown}
			}
			result, err := r.evalGateDerivedCached(gate, base, slots)
			if err != nil {
				return failedDerivedResult(gate)
			}
			r.mu.Lock()
			if capture := r.gateCapture; capture != nil && capture.actorID == actorID {
				capture.slots = slots
				capture.derived = result
				capture.captured = true
			}
			r.mu.Unlock()
			return result
		}
		return gategen.NewGateActor(actorID, gategen.GateActorConfig{
			State:     sm,
			Publisher: r.pub,
			Reminders: r.sched,
			Domain: gategen.GateDomainAdapter{
				State:   sm,
				Derived: derived,
			},
			AuthzEpoch:        func(gategen.GateControl) uint64 { return r.currentAuthzEpoch() },
			SkipUnchangedSave: true,
		})
	})
}

func (r *replayRun) initTimeoutHarness() {
	r.timeoutH = actorrt.NewMemHarness(func(actorID string, sm *actorrt.MemStateManager) *timeoutgen.TimeoutActor {
		return timeoutgen.NewTimeoutActor(actorID, timeoutgen.TimeoutActorConfig{
			State:     sm,
			Publisher: r.pub,
			Reminders: r.sched,
			Domain:    timeoutgen.TimeoutDomainAdapter{State: sm},
			AuthzEpoch: func(timeoutgen.TimeoutControl) uint64 {
				return r.currentAuthzEpoch()
			},
			SkipUnchangedSave: true,
		})
	})
}

func (r *replayRun) initReflexHarness() {
	r.reflexH = actorrt.NewMemHarness(func(actorID string, sm *actorrt.MemStateManager) *reflexgen.ReflexActor {
		effects := &reflexgen.ReflexEffectsAdapter{
			State:  sm,
			Runner: r.runner,
		}
		return reflexgen.NewReflexActor(actorID, reflexgen.ReflexActorConfig{
			State:     sm,
			Publisher: r.pub,
			Reminders: r.sched,
			Domain: reflexgen.ReflexDomainAdapter{
				State:      sm,
				LogicalNow: r.currentLogicalNow,
			},
			Effects: effects.ActorEffects(),
			AuthzEpoch: func(reflexgen.ReflexControl) uint64 {
				return r.currentAuthzEpoch()
			},
			SkipUnchangedSave: true,
		})
	})
}

func (r *replayRun) initBus() {
	r.pub = &routingPublisher{run: r}
	r.invoker = &replayInvoker{run: r}
	turnInvoker, _ := relay.NewTurnLockedInvoker(r.invoker)
	r.bus = relay.NewInMemoryBus(turnInvoker, relay.BusOptions{DisableWakeWait: true})
	r.pub.bus = r.bus
}

func getCompiledReplayPlan(plan *lang.CompiledPlan) (*compiledReplayPlan, error) {
	compiledReplayPlans.mu.Lock()
	if cached, ok := compiledReplayPlans.entries[plan]; ok {
		compiledReplayPlans.mu.Unlock()
		return cached, nil
	}
	compiledReplayPlans.mu.Unlock()

	compiled, err := compileReplayPlan(plan)
	if err != nil {
		return nil, err
	}
	compiledReplayPlans.mu.Lock()
	if cached, ok := compiledReplayPlans.entries[plan]; ok {
		compiledReplayPlans.mu.Unlock()
		return cached, nil
	}
	if len(compiledReplayPlans.order) >= replayPlanCacheLimit {
		oldest := compiledReplayPlans.order[0]
		delete(compiledReplayPlans.entries, oldest)
		compiledReplayPlans.order = compiledReplayPlans.order[1:]
	}
	compiledReplayPlans.entries[plan] = compiled
	compiledReplayPlans.order = append(compiledReplayPlans.order, plan)
	compiledReplayPlans.mu.Unlock()
	return compiled, nil
}

func compileReplayPlan(plan *lang.CompiledPlan) (*compiledReplayPlan, error) {
	eval, err := NewExprEvaluator(plan)
	if err != nil {
		return nil, err
	}
	gates := sortedGateNodes(plan.Gates)
	timeouts := sortedTimeoutNodes(plan.Timeouts)
	reflexes := sortedReflexNodes(plan.Reflexes)
	compiled := &compiledReplayPlan{
		eval:           eval,
		gates:          gates,
		timeouts:       timeouts,
		reflexes:       reflexes,
		reflexByAddr:   make(map[string]lang.PlanExternalNode, len(reflexes)),
		reflexByOn:     make(map[string][]lang.PlanExternalNode),
		reflexBounds:   make(map[string]string, len(reflexes)),
		timeoutGates:   make(map[string]string, len(timeouts)),
		gateRoutes:     make(map[string][]gateRoute),
		gateDefs:       make(map[string]*compiledGate, len(gates)*3),
		providers:      make(map[string]string, len(plan.Providers)),
		retireBySrc:    make(map[string][]int),
		gateAddrByName: make(map[string]string, len(gates)),
		gateMergeNames: make(map[string][]string, len(gates)),
		mergeOnSlots:   make(map[gateMergeKey][][]string),
	}
	compiled.indexReflexes(gates, reflexes)
	compiled.indexTimeouts(gates, timeouts)
	compiled.indexGates(eval, gates)
	compiled.indexProviders(plan.Providers)
	compiled.indexRetireRules(plan.RetireRules)
	compiled.needs = compileReplayPlanNeeds(eval, gates, timeouts, reflexes)
	compiled.buildGateRoutes(eval, gates)
	return compiled, nil
}

func (c *compiledReplayPlan) indexReflexes(gates []lang.PlanGateNode, reflexes []lang.PlanExternalNode) {
	for _, node := range reflexes {
		c.reflexByAddr[node.Address] = node
		onExpr := normalizeExpr(node.OnExpr)
		c.reflexByOn[onExpr] = append(c.reflexByOn[onExpr], node)
		c.reflexBounds[node.Address] = boundGateForReflex(gates, node)
	}
}

func (c *compiledReplayPlan) indexTimeouts(gates []lang.PlanGateNode, timeouts []lang.PlanTimeoutNode) {
	for _, node := range timeouts {
		c.timeoutGates[node.Address] = timeoutGateRef(gates, node)
	}
}

func (c *compiledReplayPlan) indexGates(eval *ExprEvaluator, gates []lang.PlanGateNode) {
	for _, gate := range gates {
		gateAddr := planGateAddress(gate)
		name := strings.TrimPrefix(gateAddr, "gate.")
		if name == "" {
			name = gate.Name
		}
		if name != "" {
			c.gateNames = append(c.gateNames, name)
			c.gateAddrByName[name] = gateAddr
		}
		compiledGate := c.indexGateMerge(eval, gateAddr)
		if compiledGate != nil {
			c.gateDefs[gateAddr] = compiledGate
			if name != "" {
				c.gateDefs[name] = compiledGate
				c.gateDefs["gate."+name] = compiledGate
			}
			if gate.Name != "" {
				c.gateDefs[gate.Name] = compiledGate
				c.gateDefs["gate."+gate.Name] = compiledGate
			}
		}
	}
	slices.Sort(c.gateNames)
}

func (c *compiledReplayPlan) indexGateMerge(eval *ExprEvaluator, gateAddr string) *compiledGate {
	compiledGate := eval.findGate(gateAddr)
	if compiledGate == nil {
		return nil
	}
	mergeNames := sortedMapKeys(compiledGate.merge)
	c.gateMergeNames[gateAddr] = mergeNames
	for _, slotName := range mergeNames {
		merge := compiledGate.merge[slotName]
		argOnSlots := make([][]string, len(merge.args))
		for i, expr := range merge.args {
			argOnSlots[i] = collectOnSlots(expr)
		}
		c.mergeOnSlots[gateMergeKey{gateAddr: gateAddr, slotName: slotName}] = argOnSlots
	}
	return compiledGate
}

func (c *compiledReplayPlan) indexProviders(providers []lang.PlanProvider) {
	for _, provider := range providers {
		name := strings.TrimSpace(provider.Name)
		if name == "" {
			continue
		}
		if provider.Address != "" {
			c.providers[provider.Address] = name
		}
		if provider.Name != "" {
			c.providers[provider.Name] = name
		}
	}
}

func (c *compiledReplayPlan) indexRetireRules(rules []lang.PlanRetireRule) {
	for i, rule := range rules {
		source := normalizeExpr(rule.OnExpr)
		c.retireBySrc[source] = append(c.retireBySrc[source], i)
	}
}

func (c *compiledReplayPlan) buildGateRoutes(eval *ExprEvaluator, gates []lang.PlanGateNode) {
	for _, gate := range gates {
		gateAddr := planGateAddress(gate)
		compiledGate := eval.findGate(gateAddr)
		bySource := make(map[string][]lang.PlanGateOnSlot)
		var sourceOrder []string
		for _, slot := range gate.OnSlots {
			source := normalizeExpr(slot.FromExpr)
			if _, ok := bySource[source]; !ok {
				sourceOrder = append(sourceOrder, source)
			}
			bySource[source] = append(bySource[source], slot)
		}
		for _, source := range sourceOrder {
			route := gateRoute{gateAddr: gateAddr, gate: compiledGate, gateObsNeeds: c.needs.gateObs[gateAddr]}
			for _, slot := range bySource[source] {
				route.slots = append(route.slots, c.buildRouteSlot(gateAddr, compiledGate, slot))
			}
			c.gateRoutes[source] = append(c.gateRoutes[source], route)
		}
	}
}

func (c *compiledReplayPlan) buildRouteSlot(gateAddr string, compiledGate *compiledGate, slot lang.PlanGateOnSlot) routeSlot {
	out := routeSlot{name: slot.Name}
	if compiledGate == nil {
		return out
	}
	compiledSlot, ok := compiledGate.onSlots[slot.Name]
	if !ok {
		return out
	}
	out.compiled = compiledSlot
	out.hasCompiled = true
	key := gateSlotKey{gateAddr: gateAddr, slotName: slot.Name}
	out.keyNeeds = c.needs.slotKey[key]
	out.whenNeeds = c.needs.slotWhen[key]
	return out
}

func compileReplayPlanNeeds(eval *ExprEvaluator, gates []lang.PlanGateNode, timeouts []lang.PlanTimeoutNode, reflexes []lang.PlanExternalNode) *replayPlanNeeds {
	needs := &replayPlanNeeds{
		slotKey:        make(map[gateSlotKey]varNeeds),
		slotWhen:       make(map[gateSlotKey]varNeeds),
		gateObs:        make(map[string]varNeeds, len(gates)),
		gateDerived:    make(map[string]varNeeds, len(gates)),
		timeout:        make(map[string]varNeeds, len(timeouts)),
		reflexRequire:  make(map[string]varNeeds, len(reflexes)),
		reflexDispatch: make(map[string]varNeeds, len(reflexes)),
		retire:         make([]varNeeds, len(eval.retireRules)),
	}
	for _, gate := range gates {
		gateAddr := planGateAddress(gate)
		compiledGate := eval.findGate(gateAddr)
		if compiledGate == nil {
			continue
		}
		for _, slot := range gate.OnSlots {
			compiledSlot, ok := compiledGate.onSlots[slot.Name]
			if !ok {
				continue
			}
			key := gateSlotKey{gateAddr: gateAddr, slotName: slot.Name}
			needs.slotKey[key] = expressionNeeds(eval, compiledSlot.keyExpr)
			needs.slotWhen[key] = expressionNeeds(eval, compiledSlot.whenExpr)
		}
		var obsNeeds varNeeds
		for _, name := range sortedMapKeys(compiledGate.merge) {
			for _, arg := range compiledGate.merge[name].args {
				obsNeeds |= expressionNeeds(eval, arg)
			}
		}
		needs.gateObs[gateAddr] = obsNeeds
		var derivedNeeds varNeeds
		for _, pin := range compiledGate.derived {
			derivedNeeds |= expressionNeeds(eval, pin.expr)
		}
		derivedNeeds |= expressionNeeds(eval, compiledGate.gcExpr)
		needs.gateDerived[gateAddr] = derivedNeeds
	}
	for _, node := range timeouts {
		if compiledTimeout := eval.findTimeout(node.Address); compiledTimeout != nil {
			needs.timeout[node.Address] = expressionNeeds(eval, compiledTimeout.whileExpr)
		}
	}
	for _, node := range reflexes {
		compiledReflex := eval.findReflex(node.Address)
		if compiledReflex == nil {
			continue
		}
		var requireNeeds varNeeds
		requireNeeds |= expressionNeeds(eval, compiledReflex.requireCond)
		for _, expr := range compiledReflex.unchangedExprs {
			requireNeeds |= expressionNeeds(eval, expr)
		}
		needs.reflexRequire[node.Address] = requireNeeds
		dispatchNeeds := requireNeeds | expressionNeeds(eval, compiledReflex.whenExpr)
		for _, expr := range compiledReflex.attrs {
			dispatchNeeds |= expressionNeeds(eval, expr)
		}
		needs.reflexDispatch[node.Address] = dispatchNeeds
	}
	for i := range eval.retireRules {
		needs.retire[i] = expressionNeeds(eval, eval.retireRules[i].whenExpr)
	}
	return needs
}

func expressionNeeds(eval *ExprEvaluator, expr hclsyntax.Expression) varNeeds {
	if expr == nil {
		return 0
	}
	if len(eval.localOrder) > 0 {
		return needAll
	}
	var needs varNeeds
	for _, traversal := range hclsyntax.Variables(expr) {
		switch traversal.RootName() {
		case "self":
			needs |= needSelf
		case "on":
			needs |= needOn
		case "gate":
			needs |= needGate
		}
	}
	return needs
}

func initialLogicalNow(cfg ReplayConfig) time.Time {
	if !cfg.StartAt.IsZero() {
		return cfg.StartAt.UTC()
	}
	return time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
}

func (r *replayRun) close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.mu.Unlock()
	if r.bus != nil {
		r.bus.Close()
	}
}

func (r *replayRun) currentLogicalNow() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.logicalNow
}

func (r *replayRun) currentAuthzEpoch() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.authzEpoch
}

func (r *replayRun) isResolved() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.unitStatus == UnitResolved
}

func (r *replayRun) gateActorMeta(actorID string) gateActorMeta {
	r.mu.Lock()
	defer r.mu.Unlock()
	if meta, ok := r.gateActors[actorID]; ok {
		return *meta
	}
	return gateActorMeta{}
}

func (r *replayRun) execute(ctx context.Context, records []StreamRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) > 0 && r.cfg.StartAt.IsZero() {
		first := records[0]
		switch {
		case first.LogicalNow != nil:
			r.setLogicalNow(first.LogicalNow.UTC())
		case first.Kind == RecordEvent && first.Event != nil && !first.Event.ObservedAt.IsZero():
			r.setLogicalNow(first.Event.ObservedAt.UTC())
		}
	}
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch rec.Kind {
		case RecordEvent:
			if err := r.processEventRecord(ctx, rec); err != nil {
				return err
			}
		case RecordTick:
			if err := r.processTickRecord(ctx, rec); err != nil {
				return err
			}
		case RecordRevoke:
			if err := r.processRevokeRecord(ctx, rec); err != nil {
				return err
			}
		default:
			return fmt.Errorf("replay: unknown stream record kind %q", rec.Kind)
		}
	}
	return r.drain(ctx)
}

func (r *replayRun) setLogicalNow(now time.Time) {
	r.mu.Lock()
	r.logicalNow = now.UTC()
	r.mu.Unlock()
}

func (r *replayRun) advanceClockForEvent(rec StreamRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec.LogicalNow != nil {
		next := rec.LogicalNow.UTC()
		if next.Before(r.logicalNow) {
			return fmt.Errorf("replay: logical_now %s regresses behind %s", next.Format(time.RFC3339Nano), r.logicalNow.Format(time.RFC3339Nano))
		}
		r.logicalNow = next
		return nil
	}
	if rec.Event != nil && !rec.Event.ObservedAt.IsZero() {
		observed := rec.Event.ObservedAt.UTC()
		if r.logicalNow.IsZero() || observed.After(r.logicalNow) {
			r.logicalNow = observed
		}
	}
	return nil
}

func (r *replayRun) advanceClockForTick(rec StreamRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec.LogicalNow != nil {
		next := rec.LogicalNow.UTC()
		if next.Before(r.logicalNow) {
			return fmt.Errorf("replay: logical_now %s regresses behind %s", next.Format(time.RFC3339Nano), r.logicalNow.Format(time.RFC3339Nano))
		}
		r.logicalNow = next
	}
	if rec.AdvanceMS < 0 {
		return fmt.Errorf("replay: tick advance_ms %d must not be negative", rec.AdvanceMS)
	}
	if rec.AdvanceMS > 0 {
		r.logicalNow = r.logicalNow.Add(time.Duration(rec.AdvanceMS) * time.Millisecond)
	}
	return nil
}

func (r *replayRun) processEventRecord(ctx context.Context, rec StreamRecord) error {
	if rec.Event == nil {
		return errors.New("replay: event record requires event")
	}
	if err := r.advanceClockForEvent(rec); err != nil {
		return err
	}
	r.mu.Lock()
	r.eventsProcessed++
	resolved := r.unitStatus == UnitResolved
	r.mu.Unlock()

	if err := r.drain(ctx); err != nil {
		return err
	}
	if resolved || r.isResolved() {
		return nil
	}
	ev, err := r.hydrateEvent(ctx, rec.Event)
	if err != nil {
		return err
	}
	if err := r.processEvent(ctx, ev); err != nil {
		return err
	}
	return r.drain(ctx)
}

func (r *replayRun) processTickRecord(ctx context.Context, rec StreamRecord) error {
	if err := r.advanceClockForTick(rec); err != nil {
		return err
	}
	r.mu.Lock()
	r.ticksProcessed++
	r.mu.Unlock()
	return r.drain(ctx)
}

func (r *replayRun) processRevokeRecord(ctx context.Context, rec StreamRecord) error {
	if rec.AuthzEpoch == 0 {
		return errors.New("replay: revoke record requires authz_epoch greater than zero")
	}
	r.mu.Lock()
	if rec.AuthzEpoch < r.authzEpoch {
		current := r.authzEpoch
		r.mu.Unlock()
		return fmt.Errorf("replay: revoke authz_epoch %d regresses behind %d", rec.AuthzEpoch, current)
	}
	r.authzEpoch = rec.AuthzEpoch
	epoch := r.authzEpoch
	r.mu.Unlock()
	if err := r.revokeAllActors(ctx, epoch); err != nil {
		return err
	}
	return r.drain(ctx)
}

func (r *replayRun) hydrateEvent(ctx context.Context, ev *protocol.EventEnvelope) (*protocol.EventEnvelope, error) {
	if len(ev.Payload) != 0 || ev.PayloadRef == "" {
		return ev, nil
	}
	out := cloneEventEnvelope(ev)
	if r.cfg.Blobs == nil {
		return nil, fmt.Errorf("replay: event %q payload_ref %q requires blob store", out.EventID, out.PayloadRef)
	}
	body, err := r.cfg.Blobs.Get(ctx, out.PayloadRef)
	if err != nil {
		return nil, fmt.Errorf("replay: hydrate event %q: %w", out.EventID, err)
	}
	sum := sha256.Sum256(body)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	if digest != out.PayloadRef {
		return nil, fmt.Errorf("replay: event %q payload_ref digest mismatch: got %s want %s", out.EventID, digest, out.PayloadRef)
	}
	out.Payload = bytes.Clone(body)
	return out, nil
}

func cloneEventEnvelope(in *protocol.EventEnvelope) *protocol.EventEnvelope {
	if in == nil {
		return nil
	}
	out := *in
	out.RootEventIDs = slices.Clone(in.RootEventIDs)
	out.Payload = bytes.Clone(in.Payload)
	if in.OccurredAt != nil {
		occurred := *in.OccurredAt
		out.OccurredAt = &occurred
	}
	return &out
}

func (r *replayRun) processEvent(ctx context.Context, ev *protocol.EventEnvelope) error {
	r.resetEventEvalCaches()
	eventVal, err := eventCty(ev)
	if err != nil {
		return err
	}
	touchedGates := make(map[string]struct{})
	var pendings []*pendingDispatch
	defer func() {
		for _, p := range pendings {
			p.closeRouting()
		}
	}()
	if err := r.routeGates(ctx, ev, nil, eventVal, touchedGates, &pendings); err != nil {
		return err
	}
	snapshots := r.snapshotGates()
	if err := r.routeTimeouts(ctx, ev, nil, eventVal, touchedGates, snapshots); err != nil {
		return err
	}
	retired, err := r.evaluateRetire(ctx, ev, nil, eventVal, snapshots)
	if err != nil {
		return err
	}
	for _, p := range pendings {
		p.snapshots = snapshots
		p.closeRouting()
	}
	if err := r.flushDeferredOutbox(ctx); err != nil {
		return err
	}
	if retired {
		return nil
	}
	if err := r.barrier.wait(ctx); err != nil {
		return err
	}
	if err := r.dispatchDirectReflexes(ctx, ev, nil, eventVal, snapshots); err != nil {
		return err
	}
	return nil
}

func (r *replayRun) resetEventEvalCaches() {
	r.evalCtyMu.Lock()
	clear(r.selfCtyCache)
	clear(r.onCtySingleCache)
	r.evalCtyMu.Unlock()
}

func (r *replayRun) routeGates(ctx context.Context, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, touchedGates map[string]struct{}, pendings *[]*pendingDispatch) error {
	source := normalizeExpr(canonicalEventSource(ev))
	snapshots := r.snapshotGates()
	routeHCL := r.acquireHCLContext()
	defer r.releaseHCLContext(routeHCL)
	for _, route := range r.gateRoutes[source] {
		if route.gate == nil {
			return fmt.Errorf("replay: unknown gate %q", route.gateAddr)
		}
		var err error
		if len(route.slots) == 1 {
			snapshots, err = r.routeGateSingle(ctx, route, ev, evMap, eventVal, snapshots, touchedGates, pendings, routeHCL)
		} else {
			snapshots, err = r.routeGateMulti(ctx, route, ev, evMap, eventVal, snapshots, touchedGates, pendings, routeHCL)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *replayRun) routeGateSingle(ctx context.Context, route gateRoute, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot, touchedGates map[string]struct{}, pendings *[]*pendingDispatch, routeHCL *hcl.EvalContext) (map[string]map[string]GateSnapshot, error) {
	key, ok, err := r.evalRouteSlot(route.gate, route.gateAddr, route.slots[0], ev, evMap, eventVal, snapshots, routeHCL)
	if err != nil || !ok {
		return snapshots, err
	}
	evalCtx := EvalContext{SelfKey: key, BoundGate: route.gateAddr, SelfEvent: evMap, OnSlot: r.routeOnSlot, Gates: snapshots}
	if err := r.populateHCLContextCached(routeHCL, evalCtx, eventVal, route.gateObsNeeds); err != nil {
		return snapshots, err
	}
	observations, err := r.evalGateObservationsWithContext(route.gate, evalCtx, routeHCL)
	if err != nil || len(observations) == 0 {
		return snapshots, err
	}
	return r.applyGateObservations(ctx, ev, evMap, eventVal, route.gateAddr, key, observations, snapshots, touchedGates, pendings)
}

func (r *replayRun) routeGateMulti(ctx context.Context, route gateRoute, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot, touchedGates map[string]struct{}, pendings *[]*pendingDispatch, routeHCL *hcl.EvalContext) (map[string]map[string]GateSnapshot, error) {
	clear(r.routeByKey)
	for _, slot := range route.slots {
		key, ok, err := r.evalRouteSlot(route.gate, route.gateAddr, slot, ev, evMap, eventVal, snapshots, routeHCL)
		if err != nil {
			return snapshots, err
		}
		if !ok {
			continue
		}
		r.routeByKey[key] = append(r.routeByKey[key], slot.name)
	}
	r.routeKeys = r.routeKeys[:0]
	for key := range r.routeByKey {
		r.routeKeys = append(r.routeKeys, key)
	}
	if len(r.routeKeys) > 1 {
		slices.Sort(r.routeKeys)
	}
	for _, key := range r.routeKeys {
		clear(r.routeOnSlot)
		for _, name := range r.routeByKey[key] {
			r.routeOnSlot[name] = evMap
		}
		evalCtx := EvalContext{SelfKey: key, BoundGate: route.gateAddr, SelfEvent: evMap, OnSlot: r.routeOnSlot, Gates: snapshots}
		if err := r.populateHCLContextCached(routeHCL, evalCtx, eventVal, route.gateObsNeeds); err != nil {
			return snapshots, err
		}
		observations, err := r.evalGateObservationsWithContext(route.gate, evalCtx, routeHCL)
		if err != nil {
			return snapshots, err
		}
		if len(observations) == 0 {
			continue
		}
		snapshots, err = r.applyGateObservations(ctx, ev, evMap, eventVal, route.gateAddr, key, observations, snapshots, touchedGates, pendings)
		if err != nil {
			return snapshots, err
		}
	}
	return snapshots, nil
}

func (r *replayRun) evalRouteSlot(gate *compiledGate, gateAddr string, slot routeSlot, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot, routeHCL *hcl.EvalContext) (string, bool, error) {
	if !slot.hasCompiled {
		return "", false, fmt.Errorf("replay: unknown gate %q slot %q", gateAddr, slot.name)
	}
	clear(r.routeOnSlot)
	r.routeOnSlot[slot.name] = evMap
	keyCtx := EvalContext{SelfKey: ev.ResourceKey, SelfEvent: evMap, OnSlot: r.routeOnSlot, Gates: snapshots}
	if err := r.populateHCLContextCached(routeHCL, keyCtx, eventVal, slot.keyNeeds); err != nil {
		return "", false, err
	}
	key, err := r.evalSlotKeyWithContext(gate, slot.compiled, keyCtx, routeHCL)
	if err != nil {
		return "", false, err
	}
	if slot.compiled.whenExpr == nil {
		return key, true, nil
	}
	whenCtx := EvalContext{SelfKey: key, BoundGate: gateAddr, SelfEvent: evMap, OnSlot: r.routeOnSlot, Gates: snapshots}
	if err := r.populateHCLContextCached(routeHCL, whenCtx, eventVal, slot.whenNeeds); err != nil {
		return "", false, err
	}
	ok, err := r.evalSlotWhenWithContext(slot.compiled, whenCtx, routeHCL)
	if err != nil {
		return "", false, err
	}
	return key, ok, nil
}

func (r *replayRun) applyGateObservations(ctx context.Context, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, gateAddr, key string, observations []gatedomain.SlotObservation, snapshots map[string]map[string]GateSnapshot, touchedGates map[string]struct{}, pendings *[]*pendingDispatch) (map[string]map[string]GateSnapshot, error) {
	actorID := compositeID("gate", gateAddr, key)
	actor, meta := r.getOrCreateGateActor(actorID, gateAddr, key)
	token := r.dispatchToken("gate", gateAddr, key)
	pending := newPendingDispatch(token, "gate", gateAddr, "", key, evMap)
	r.putPending(pending)
	logicalNow := r.currentLogicalNow()
	capture := &gateStateCapture{actorID: actorID}
	r.mu.Lock()
	r.gateCapture = capture
	r.mu.Unlock()
	result, applyErr := actor.ApplyEvent(ctx, actors.GateApplyReq{
		Observations: observations,
		LogicalNow:   logicalNow,
		DownstreamID: token,
		OperationID:  token,
	})
	r.mu.Lock()
	if r.gateCapture == capture {
		r.gateCapture = nil
	}
	r.mu.Unlock()
	if applyErr != nil {
		r.deletePending(token)
		return snapshots, applyErr
	}
	var state gatedomain.GateState
	if capture.captured {
		state = gatedomain.GateState{
			Slots:    capture.slots,
			Pins:     capture.derived.Pins,
			Conflict: result.Conflict,
		}
		if result.Conflict {
			pins := make(map[string]gatedomain.TriBool, len(state.Pins))
			for pin := range state.Pins {
				pins[pin] = gatedomain.TriUnknown
			}
			state.Pins = pins
		}
		if capture.derived.GCWhen == gatedomain.TriTrue && !result.Conflict {
			resolvedAt := logicalNow.UTC()
			state.ResolvedAt = &resolvedAt
		}
	} else {
		var stateErr error
		state, stateErr = r.readGateState(ctx, actorID)
		if stateErr != nil {
			r.deletePending(token)
			return snapshots, stateErr
		}
	}
	r.setGateState(meta.addr, meta.key, state)
	snapshots = r.snapshotGates()
	touchedGates[gateAddr] = struct{}{}
	if len(result.Rising) == 0 {
		r.deletePending(token)
		pending.closeRouting()
		return snapshots, nil
	}
	for _, pin := range result.Rising {
		count := r.incrementRisingCount(gateAddr, pin)
		candidates, candErr := r.risingCandidates(gateAddr, key, pin, count, ev, evMap, eventVal, snapshots)
		if candErr != nil {
			r.deletePending(token)
			pending.closeRouting()
			return snapshots, candErr
		}
		pending.candidates = append(pending.candidates, candidates...)
	}
	*pendings = append(*pendings, pending)
	return snapshots, nil
}

func (r *replayRun) risingCandidates(gateAddr, key, pin string, count uint64, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot) ([]reflexTrigger, error) {
	sourceExpr := "rising(" + gateAddr + "." + pin + ")"
	edgeKey := gateAddr + "." + pin + "#" + strconv.FormatUint(count, 10)
	var out []reflexTrigger
	for _, node := range r.reflexByOn[normalizeExpr(sourceExpr)] {
		bound := gateAddr
		ctx := EvalContext{SelfKey: key, BoundGate: bound, SelfEvent: evMap, Gates: snapshots}
		_, digests, err := r.evalReflexRequireCached(node.Address, ctx, eventVal)
		if err != nil {
			return nil, err
		}
		out = append(out, reflexTrigger{
			reflexAddr:      node.Address,
			key:             key,
			eventID:         ev.EventID,
			edgeKey:         edgeKey,
			triggerSeq:      count,
			expectedDigests: digests,
			eventMap:        evMap,
			eventVal:        eventVal,
			boundGate:       bound,
		})
	}
	return out, nil
}

func (r *replayRun) routeTimeouts(ctx context.Context, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, touchedGates map[string]struct{}, snapshots map[string]map[string]GateSnapshot) error {
	if len(touchedGates) == 0 {
		return nil
	}
	for _, node := range r.timeouts {
		gateAddr := r.timeoutGates[node.Address]
		if gateAddr == "" {
			continue
		}
		if _, ok := touchedGates[gateAddr]; !ok {
			continue
		}
		byKey := snapshots[gateAddr]
		if len(byKey) == 0 {
			continue
		}
		if len(byKey) == 1 {
			for key := range byKey {
				if err := r.applyTimeoutForGateKey(ctx, node, gateAddr, key, evMap, eventVal, snapshots); err != nil {
					return err
				}
			}
			continue
		}
		r.routeKeys = r.routeKeys[:0]
		for key := range byKey {
			r.routeKeys = append(r.routeKeys, key)
		}
		slices.Sort(r.routeKeys)
		for _, key := range r.routeKeys {
			if err := r.applyTimeoutForGateKey(ctx, node, gateAddr, key, evMap, eventVal, snapshots); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *replayRun) applyTimeoutForGateKey(ctx context.Context, node lang.PlanTimeoutNode, gateAddr, key string, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot) error {
	evalCtx := EvalContext{SelfKey: key, BoundGate: gateAddr, SelfEvent: evMap, Gates: snapshots}
	active, err := r.evalTimeoutWhileCached(node.Address, evalCtx, eventVal)
	if err != nil {
		return err
	}
	return r.applyTimeoutCondition(ctx, node, key, active)
}

func (r *replayRun) applyTimeoutCondition(ctx context.Context, node lang.PlanTimeoutNode, key string, active bool) error {
	actorID := compositeID("timeout", node.Address, key)
	_, _ = r.getOrCreateTimeoutActor(actorID, node.Address, key)
	phase := r.timeoutPhase(actorID)
	if active {
		if phase == timeoutdomain.PhaseIdle || phase == "" {
			actor := r.timeoutH.GetOrCreate(actorID)
			_, armErr := actor.Arm(ctx, actors.TimeoutArmReq{
				LogicalNow:  r.currentLogicalNow(),
				After:       time.Duration(node.AfterNS),
				RepeatEvery: time.Duration(node.RepeatEveryNS),
			})
			if armErr != nil && !errors.Is(armErr, actorrt.ErrPreconditionFailed) {
				return armErr
			}
			if armErr == nil {
				r.setTimeoutPhase(actorID, timeoutdomain.PhaseArmed)
			} else if syncErr := r.syncTimeoutPhase(ctx, actorID); syncErr != nil {
				return syncErr
			}
		}
	} else {
		if phase == timeoutdomain.PhaseArmed || phase == timeoutdomain.PhaseExpired {
			actor := r.timeoutH.GetOrCreate(actorID)
			_, disarmErr := actor.Disarm(ctx, actors.TimeoutDisarmReq{LogicalNow: r.currentLogicalNow()})
			if disarmErr != nil && !errors.Is(disarmErr, actorrt.ErrPreconditionFailed) {
				return disarmErr
			}
			if disarmErr == nil {
				r.setTimeoutPhase(actorID, timeoutdomain.PhaseIdle)
			} else if syncErr := r.syncTimeoutPhase(ctx, actorID); syncErr != nil {
				return syncErr
			}
		}
	}
	return nil
}

func (r *replayRun) evaluateRetire(ctx context.Context, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot) (bool, error) {
	source := normalizeExpr(canonicalEventSource(ev))
	for _, i := range r.retireBySrc[source] {
		rule := r.cfg.Plan.RetireRules[i]
		evalCtx := EvalContext{SelfKey: ev.ResourceKey, SelfEvent: evMap, Gates: snapshots}
		match, err := r.evalRetireWhenCached(i, evalCtx, eventVal)
		if err != nil {
			return false, err
		}
		if !match {
			continue
		}
		r.mu.Lock()
		if r.unitStatus == UnitResolved {
			r.mu.Unlock()
			return true, nil
		}
		r.unitStatus = UnitResolved
		r.retireReason = rule.Reason
		r.authzEpoch++
		epoch := r.authzEpoch
		r.mu.Unlock()
		if err := r.revokeAllActors(ctx, epoch); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (r *replayRun) dispatchDirectReflexes(ctx context.Context, ev *protocol.EventEnvelope, evMap map[string]any, eventVal cty.Value, snapshots map[string]map[string]GateSnapshot) error {
	if r.isResolved() {
		return nil
	}
	source := normalizeExpr(canonicalEventSource(ev))
	for _, node := range r.reflexByOn[source] {
		bound := r.reflexBounds[node.Address]
		evalCtx := EvalContext{SelfKey: ev.ResourceKey, BoundGate: bound, SelfEvent: evMap, Gates: snapshots}
		when, err := r.evalReflexWhenCached(node.Address, evalCtx, eventVal)
		if err != nil {
			return err
		}
		if !when {
			continue
		}
		_, currentDigests, err := r.evalReflexRequireCached(node.Address, evalCtx, eventVal)
		if err != nil {
			return err
		}
		trigger := reflexTrigger{
			reflexAddr:      node.Address,
			key:             ev.ResourceKey,
			eventID:         ev.EventID,
			edgeKey:         ev.EventID,
			triggerSeq:      0,
			expectedDigests: currentDigests,
			eventMap:        evMap,
			eventVal:        eventVal,
			boundGate:       bound,
		}
		if err := r.dispatchReflex(ctx, trigger, snapshots); err != nil {
			return err
		}
	}
	return nil
}

func (r *replayRun) dispatchReflex(ctx context.Context, trigger reflexTrigger, snapshots map[string]map[string]GateSnapshot) error {
	node, ok := r.findReflexNode(trigger.reflexAddr)
	if !ok {
		return fmt.Errorf("replay: unknown reflex %q", trigger.reflexAddr)
	}
	operationID := deterministicOperationID(r.cfg.Plan.PlanRevision, trigger.reflexAddr, trigger.key, trigger.edgeKey, trigger.triggerSeq)
	authzEpoch, resolved, duplicate := r.claimReflexOperation(operationID)
	if duplicate || resolved {
		return nil
	}
	if snapshots == nil {
		snapshots = r.snapshotGates()
	}
	evalCtx := EvalContext{SelfKey: trigger.key, BoundGate: trigger.boundGate, SelfEvent: trigger.eventMap, Gates: snapshots}
	when, conditionMet, currentDigests, attrs, err := r.evalReflexDispatchCached(node.Address, evalCtx, trigger.eventVal)
	if err != nil || !when {
		return err
	}
	expected := trigger.expectedDigests
	if expected == nil {
		expected = currentDigests
	}
	payload, err := json.Marshal(attrs)
	if err != nil {
		return err
	}
	actionReq, require := r.buildReflexDispatchRequest(node, trigger, operationID, authzEpoch, resolved, conditionMet, expected, currentDigests, payload)
	return r.invokeReflexActor(ctx, node, trigger, operationID, actionReq, require)
}

func (r *replayRun) claimReflexOperation(operationID string) (uint64, bool, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.seenOperations[operationID]; seen {
		return 0, false, true
	}
	r.seenOperations[operationID] = struct{}{}
	return r.authzEpoch, r.unitStatus == UnitResolved, false
}

func (r *replayRun) buildReflexDispatchRequest(node lang.PlanExternalNode, trigger reflexTrigger, operationID string, authzEpoch uint64, resolved, conditionMet bool, expected, currentDigests map[string]string, payload []byte) (spi.ActionRequest, reflexdomain.RequireSnapshot) {
	eventID := trigger.eventID
	if strings.TrimSpace(eventID) == "" {
		eventID = operationID
	}
	actionReq := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:      trigger.key,
			EventID:          eventID,
			OperationID:      operationID,
			PlanRevision:     r.cfg.Plan.PlanRevision,
			SnapshotRevision: 1,
			AuthzEpoch:       authzEpoch,
		},
		Provider:    r.providerName(node.Provider),
		ActionType:  node.TypeName,
		Idempotency: spi.IdempotencyClass(node.Idempotency),
		Execution:   node.Execution,
		Timeout:     time.Duration(node.TimeoutNS),
		PayloadJSON: payload,
	}
	require := reflexdomain.RequireSnapshot{
		ActiveAuthzEpoch: authzEpoch,
		RuleRevoked:      resolved,
		ConditionMet:     conditionMet,
		ExpectedDigests:  expected,
		CurrentDigests:   currentDigests,
	}
	return actionReq, require
}

func (r *replayRun) invokeReflexActor(ctx context.Context, node lang.PlanExternalNode, trigger reflexTrigger, operationID string, actionReq spi.ActionRequest, require reflexdomain.RequireSnapshot) error {
	actorID := compositeID("reflex", node.Address, trigger.key, operationID)
	actor, meta := r.getOrCreateReflexActor(actorID, node.Address, trigger.key, operationID)
	key := wakeWaitKey{actorType: "reflex", actorID: actorID, method: "RunStep"}
	waiter := r.registerWakeWaiter(key)
	decision, dispatchErr := actor.EvaluateAndDispatch(ctx, actors.ReflexDispatchReq{ActionSpec: actionReq, Require: require})
	if dispatchErr != nil {
		r.removeWakeWaiter(key)
		return dispatchErr
	}
	if decision.Kind == reflexdomain.DecisionExecute {
		if err := r.waitForWake(ctx, waiter); err != nil {
			return err
		}
	} else {
		r.removeWakeWaiter(key)
	}
	if decision.Kind == reflexdomain.DecisionAbort && decision.Reason == "dependency_changed" {
		r.appendWarning(fmt.Sprintf("%s[%s]: dependency_changed", meta.addr, meta.key))
	}
	return nil
}

func (r *replayRun) evalReflexDispatchCached(reflexAddr string, ctx EvalContext, eventVal cty.Value) (bool, bool, map[string]string, map[string]any, error) {
	ctx = r.eval.withGateDefs(ctx)
	reflex := r.eval.findReflex(reflexAddr)
	if reflex == nil {
		return false, false, nil, nil, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	hclCtx, err := r.buildHCLContextCached(ctx, eventVal, r.needs.reflexDispatch[reflexAddr])
	if err != nil {
		return false, false, nil, nil, err
	}
	defer r.releaseHCLContext(hclCtx)
	when := true
	if reflex.whenExpr != nil {
		tri, whenErr := EvalTriBool(reflex.whenExpr, hclCtx, ctx)
		if whenErr != nil {
			return false, false, nil, nil, whenErr
		}
		when = tri == gatedomain.TriTrue
	}
	if !when {
		return false, false, nil, nil, nil
	}
	conditionMet := true
	digests := map[string]string{}
	if reflex.node.Require != nil {
		if reflex.requireCond != nil {
			tri, condErr := EvalTriBool(reflex.requireCond, hclCtx, ctx)
			if condErr != nil {
				return false, false, nil, nil, fmt.Errorf("replay: reflex %q require.condition: %w", reflexAddr, condErr)
			}
			conditionMet = tri == gatedomain.TriTrue
		}
		digests = make(map[string]string, len(reflex.unchangedExprs))
		for i, expr := range reflex.unchangedExprs {
			val, evalErr := evalValue(expr, hclCtx, ctx)
			if evalErr != nil {
				return false, false, nil, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, evalErr)
			}
			canon, canonErr := canonicalJSON(val)
			if canonErr != nil {
				return false, false, nil, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, canonErr)
			}
			sum := sha256.Sum256(canon)
			digests[reflex.unchangedKeys[i]] = "sha256:" + hex.EncodeToString(sum[:])
		}
	}
	attrs := make(map[string]any, len(reflex.attrs))
	for _, name := range sortedMapKeys(reflex.attrs) {
		val, evalErr := evalValue(reflex.attrs[name], hclCtx, ctx)
		if evalErr != nil {
			return false, false, nil, nil, fmt.Errorf("replay: reflex %q attr %q: %w", reflexAddr, name, evalErr)
		}
		goVal, convErr := ctyToGo(val)
		if convErr != nil {
			return false, false, nil, nil, fmt.Errorf("replay: reflex %q attr %q: %w", reflexAddr, name, convErr)
		}
		attrs[name] = goVal
	}
	return true, conditionMet, digests, attrs, nil
}

func (r *replayRun) evalSlotKeyWithContext(gate *compiledGate, slot compiledGateOnSlot, ctx EvalContext, hclCtx *hcl.EvalContext) (string, error) {
	if slot.keyExpr == nil {
		return "", fmt.Errorf("replay: gate %q slot %q has no key expression", gate.node.Address, slot.name)
	}
	val, err := evalValue(slot.keyExpr, hclCtx, ctx)
	if err != nil {
		return "", fmt.Errorf("replay: gate %q slot %q key: %w", gate.node.Address, slot.name, err)
	}
	if !val.IsKnown() || val.IsNull() {
		return "", fmt.Errorf("replay: gate %q slot %q key must be known and non-null", gate.node.Address, slot.name)
	}
	switch val.Type() {
	case cty.String:
		key := val.AsString()
		if strings.TrimSpace(key) == "" {
			return "", fmt.Errorf("replay: gate %q slot %q key must not be blank", gate.node.Address, slot.name)
		}
		return key, nil
	case cty.Number:
		return numberToKey(val)
	default:
		return "", fmt.Errorf("replay: gate %q slot %q key has unsupported type %s", gate.node.Address, slot.name, val.Type().FriendlyName())
	}
}

func (r *replayRun) evalSlotWhenWithContext(slot compiledGateOnSlot, ctx EvalContext, hclCtx *hcl.EvalContext) (bool, error) {
	return r.evalPredicateWithContext(slot.whenExpr, ctx, hclCtx)
}

func (r *replayRun) evalGateObservationsWithContext(gate *compiledGate, ctx EvalContext, hclCtx *hcl.EvalContext) ([]gatedomain.SlotObservation, error) {
	var out []gatedomain.SlotObservation
	gateAddr := planGateAddress(gate.node)
	for _, slotName := range r.gateMergeNames[gateAddr] {
		merge := gate.merge[slotName]
		argOnSlots := r.mergeOnSlots[gateMergeKey{gateAddr: gateAddr, slotName: slotName}]
		if merge.op == "latest_by_revision" && !allOnSlotNamesAvailable(argOnSlots, ctx.OnSlot) {
			continue
		}
		var args []cty.Value
		for i, argExpr := range merge.args {
			if !onSlotNamesAvailable(argOnSlots[i], ctx.OnSlot) {
				continue
			}
			if args == nil {
				args = make([]cty.Value, 0, len(merge.args)-i)
			}
			val, evalErr := evalValue(argExpr, hclCtx, ctx)
			if evalErr != nil {
				return nil, fmt.Errorf("replay: gate %q merge %q: %w", gate.node.Address, slotName, evalErr)
			}
			args = append(args, val)
		}
		if len(args) == 0 {
			continue
		}
		obs, err := observationFromArgs(slotName, merge.op, args)
		if err != nil {
			return nil, fmt.Errorf("replay: gate %q merge %q: %w", gate.node.Address, slotName, err)
		}
		out = append(out, obs)
	}
	return out, nil
}

func onSlotNamesAvailable(names []string, onSlot map[string]map[string]any) bool {
	for _, name := range names {
		if _, ok := onSlot[name]; !ok {
			return false
		}
	}
	return true
}

func allOnSlotNamesAvailable(args [][]string, onSlot map[string]map[string]any) bool {
	for _, names := range args {
		if !onSlotNamesAvailable(names, onSlot) {
			return false
		}
	}
	return true
}

func (r *replayRun) evalTimeoutWhileCached(timeoutAddr string, ctx EvalContext, eventVal cty.Value) (bool, error) {
	timeout := r.eval.findTimeout(timeoutAddr)
	if timeout == nil {
		return false, fmt.Errorf("replay: unknown timeout %q", timeoutAddr)
	}
	if timeout.whileExpr == nil {
		return false, fmt.Errorf("replay: timeout %q has no while expression", timeoutAddr)
	}
	return r.evalPredicateCached(timeout.whileExpr, ctx, eventVal, r.needs.timeout[timeoutAddr])
}

func (r *replayRun) evalRetireWhenCached(ruleIdx int, ctx EvalContext, eventVal cty.Value) (bool, error) {
	if ruleIdx < 0 || ruleIdx >= len(r.eval.retireRules) {
		return false, fmt.Errorf("replay: retire rule index %d out of range", ruleIdx)
	}
	return r.evalPredicateCached(r.eval.retireRules[ruleIdx].whenExpr, ctx, eventVal, r.needs.retire[ruleIdx])
}

func (r *replayRun) evalReflexWhenCached(reflexAddr string, ctx EvalContext, eventVal cty.Value) (bool, error) {
	reflex := r.eval.findReflex(reflexAddr)
	if reflex == nil {
		return false, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	return r.evalPredicateCached(reflex.whenExpr, ctx, eventVal, r.needs.reflexDispatch[reflexAddr])
}

func (r *replayRun) evalReflexRequireCached(reflexAddr string, ctx EvalContext, eventVal cty.Value) (bool, map[string]string, error) {
	ctx = r.eval.withGateDefs(ctx)
	reflex := r.eval.findReflex(reflexAddr)
	if reflex == nil {
		return false, nil, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	if reflex.node.Require == nil {
		return true, map[string]string{}, nil
	}
	hclCtx, err := r.buildHCLContextCached(ctx, eventVal, r.needs.reflexRequire[reflexAddr])
	if err != nil {
		return false, nil, err
	}
	defer r.releaseHCLContext(hclCtx)
	condMet := true
	if reflex.requireCond != nil {
		tri, evalErr := EvalTriBool(reflex.requireCond, hclCtx, ctx)
		if evalErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.condition: %w", reflexAddr, evalErr)
		}
		condMet = tri == gatedomain.TriTrue
	}
	digests := make(map[string]string, len(reflex.unchangedExprs))
	for i, expr := range reflex.unchangedExprs {
		val, evalErr := evalValue(expr, hclCtx, ctx)
		if evalErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, evalErr)
		}
		canon, canonErr := canonicalJSON(val)
		if canonErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, canonErr)
		}
		sum := sha256.Sum256(canon)
		digests[reflex.unchangedKeys[i]] = "sha256:" + hex.EncodeToString(sum[:])
	}
	return condMet, digests, nil
}

func (r *replayRun) evalGateDerivedCached(gate *compiledGate, baseCtx EvalContext, slots map[string]gatedomain.SlotState) (gatedomain.DerivedResult, error) {
	baseCtx = r.eval.withGateDefs(baseCtx)
	hclCtx, err := r.buildBaseHCLContextCached(baseCtx, cty.EmptyObjectVal, false, r.needs.gateDerived[planGateAddress(gate.node)])
	if err != nil {
		return gatedomain.DerivedResult{}, err
	}
	defer r.releaseHCLContext(hclCtx)
	gateAddr := planGateAddress(gate.node)
	r.gateCtyMu.Lock()
	for _, name := range r.gateMergeNames[gateAddr] {
		merge := gate.merge[name]
		if state, ok := slots[name]; ok {
			val, slotErr := r.cachedGateSlotCtyLocked(gateAddr, baseCtx.SelfKey, name, state)
			if slotErr != nil {
				r.gateCtyMu.Unlock()
				return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q slot %q: %w", gate.node.Address, name, slotErr)
			}
			hclCtx.Variables[name] = val
		} else {
			hclCtx.Variables[name] = nullSlotCty(merge.op)
		}
	}
	r.gateCtyMu.Unlock()
	r.eval.bindLocals(hclCtx, baseCtx)
	result := gatedomain.DerivedResult{Pins: make(map[string]gatedomain.TriBool, len(gate.derived))}
	for _, pin := range gate.derived {
		if err := evalDerivedPin(pin, hclCtx, baseCtx, &result); err != nil {
			return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q derived %q: %w", gate.node.Address, pin.name, err)
		}
	}
	if gate.node.GC == nil {
		result.GCWhen = gatedomain.TriFalse
		return result, nil
	}
	if gate.gcExpr == nil {
		return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q gc.when is empty", gate.node.Address)
	}
	gcWhen, err := EvalTriBool(gate.gcExpr, hclCtx, baseCtx)
	if err != nil {
		return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q gc.when: %w", gate.node.Address, err)
	}
	result.GCWhen = gcWhen
	return result, nil
}

func (r *replayRun) evalPredicateCached(expr hclsyntax.Expression, ctx EvalContext, eventVal cty.Value, needs varNeeds) (bool, error) {
	ctx = r.eval.withGateDefs(ctx)
	if expr == nil {
		return true, nil
	}
	hclCtx, err := r.buildHCLContextCached(ctx, eventVal, needs)
	if err != nil {
		return false, err
	}
	defer r.releaseHCLContext(hclCtx)
	return r.evalPredicateWithContext(expr, ctx, hclCtx)
}

func (r *replayRun) evalPredicateWithContext(expr hclsyntax.Expression, ctx EvalContext, hclCtx *hcl.EvalContext) (bool, error) {
	if expr == nil {
		return true, nil
	}
	tri, err := EvalTriBool(expr, hclCtx, ctx)
	if err != nil {
		return false, err
	}
	return tri == gatedomain.TriTrue, nil
}

func (r *replayRun) buildHCLContextCached(ctx EvalContext, eventVal cty.Value, needs varNeeds) (*hcl.EvalContext, error) {
	hclCtx := r.acquireHCLContext()
	if err := r.populateHCLContextCached(hclCtx, ctx, eventVal, needs); err != nil {
		r.releaseHCLContext(hclCtx)
		return nil, err
	}
	return hclCtx, nil
}

func (r *replayRun) buildBaseHCLContextCached(ctx EvalContext, eventVal cty.Value, eventValSet bool, needs varNeeds) (*hcl.EvalContext, error) {
	hclCtx := r.acquireHCLContext()
	if err := r.populateBaseHCLContextCached(hclCtx, ctx, eventVal, eventValSet, needs); err != nil {
		r.releaseHCLContext(hclCtx)
		return nil, err
	}
	return hclCtx, nil
}

func newReplayHCLContext() any {
	return &hcl.EvalContext{Variables: make(map[string]cty.Value, 16)}
}

func (r *replayRun) acquireHCLContext() *hcl.EvalContext {
	hclCtx := r.hclPool.Get().(*hcl.EvalContext)
	hclCtx.Functions = r.eval.functions
	if hclCtx.Variables == nil {
		hclCtx.Variables = make(map[string]cty.Value, 8)
	} else {
		clear(hclCtx.Variables)
	}
	return hclCtx
}

func (r *replayRun) releaseHCLContext(hclCtx *hcl.EvalContext) {
	if hclCtx == nil {
		return
	}
	clear(hclCtx.Variables)
	hclCtx.Functions = nil
	r.hclPool.Put(hclCtx)
}

func (r *replayRun) populateHCLContextCached(hclCtx *hcl.EvalContext, ctx EvalContext, eventVal cty.Value, needs varNeeds) error {
	if err := r.populateBaseHCLContextCached(hclCtx, ctx, eventVal, true, needs); err != nil {
		return err
	}
	r.eval.bindLocals(hclCtx, ctx)
	return nil
}

func (r *replayRun) populateBaseHCLContextCached(hclCtx *hcl.EvalContext, ctx EvalContext, eventVal cty.Value, eventValSet bool, needs varNeeds) error {
	if hclCtx.Variables == nil {
		hclCtx.Variables = make(map[string]cty.Value, 8)
	} else {
		clear(hclCtx.Variables)
	}
	if !eventValSet && needs&(needSelf|needOn) != 0 {
		var err error
		eventVal, err = eventToCty(ctx.SelfEvent)
		if err != nil {
			return fmt.Errorf("replay: self.event: %w", err)
		}
	}
	if needs&needSelf != 0 {
		if err := r.populateSelfVariable(hclCtx, ctx, eventVal, needs); err != nil {
			return err
		}
	}
	if needs&needOn != 0 {
		r.populateOnVariable(hclCtx, ctx, eventVal, needs)
	}
	if needs&needGate != 0 {
		if err := r.populateGateVariable(hclCtx, ctx, needs); err != nil {
			return err
		}
	}
	return nil
}

func (r *replayRun) populateSelfVariable(hclCtx *hcl.EvalContext, ctx EvalContext, eventVal cty.Value, needs varNeeds) error {
	if needs&needSelf == 0 {
		return nil
	}
	cacheBoundGate := ctx.BoundGate
	if gate := r.gateDefs[ctx.BoundGate]; gate == nil || gate.node.KeyBy != lang.KeyTypeNumber {
		cacheBoundGate = ""
	}
	selfKey := selfCtyKey{selfKey: ctx.SelfKey, boundGate: cacheBoundGate}
	var selfVal cty.Value
	selfCached := false
	if ctx.SelfResult == nil {
		r.evalCtyMu.Lock()
		selfVal, selfCached = r.selfCtyCache[selfKey]
		r.evalCtyMu.Unlock()
	}
	if !selfCached {
		keyVal, err := r.selfKeyCty(ctx)
		if err != nil {
			return err
		}
		resultVal := cty.EmptyObjectVal
		if ctx.SelfResult != nil {
			resultVal, err = objectToCty(ctx.SelfResult)
			if err != nil {
				return fmt.Errorf("replay: self.result: %w", err)
			}
		}
		selfVal = cty.ObjectVal(map[string]cty.Value{
			"key": keyVal, "event": eventVal, "result": resultVal,
		})
		if ctx.SelfResult == nil {
			r.evalCtyMu.Lock()
			r.selfCtyCache[selfKey] = selfVal
			r.evalCtyMu.Unlock()
		}
	}
	hclCtx.Variables["self"] = selfVal
	return nil
}

func (r *replayRun) selfKeyCty(ctx EvalContext) (cty.Value, error) {
	numeric := false
	if gate := r.gateDefs[ctx.BoundGate]; gate != nil && gate.node.KeyBy == lang.KeyTypeNumber {
		numeric = true
	}
	if ctx.SelfKey == "" {
		if numeric {
			return cty.NullVal(cty.Number), nil
		}
		return cty.NullVal(cty.String), nil
	}
	if !numeric {
		return cty.StringVal(ctx.SelfKey), nil
	}
	parsed, err := cty.ParseNumberVal(ctx.SelfKey)
	if err != nil {
		return cty.NilVal, fmt.Errorf("replay: numeric gate key %q: %w", ctx.SelfKey, err)
	}
	return parsed, nil
}

func (r *replayRun) populateOnVariable(hclCtx *hcl.EvalContext, ctx EvalContext, eventVal cty.Value, needs varNeeds) {
	switch {
	case needs&needOn == 0:
		return
	case len(ctx.OnSlot) == 0:
		hclCtx.Variables["on"] = cty.EmptyObjectVal
	case len(ctx.OnSlot) == 1:
		var name string
		for slotName := range ctx.OnSlot {
			name = slotName
		}
		r.evalCtyMu.Lock()
		onVal, onCached := r.onCtySingleCache[name]
		r.evalCtyMu.Unlock()
		if !onCached {
			onVal = cty.ObjectVal(map[string]cty.Value{name: eventVal})
			r.evalCtyMu.Lock()
			r.onCtySingleCache[name] = onVal
			r.evalCtyMu.Unlock()
		}
		hclCtx.Variables["on"] = onVal
	default:
		vals := make(map[string]cty.Value, len(ctx.OnSlot))
		for _, name := range sortedMapKeys(ctx.OnSlot) {
			vals[name] = eventVal
		}
		hclCtx.Variables["on"] = objectOrEmpty(vals)
	}
}

func (r *replayRun) populateGateVariable(hclCtx *hcl.EvalContext, ctx EvalContext, needs varNeeds) error {
	if needs&needGate == 0 {
		return nil
	}
	gateObj, err := r.cachedGateObject(ctx)
	if err != nil {
		return err
	}
	hclCtx.Variables["gate"] = gateObj
	return nil
}

func (r *replayRun) cachedGateObject(ctx EvalContext) (cty.Value, error) {
	r.gateCtyMu.Lock()
	key := gateVarsKey{boundGate: ctx.BoundGate, selfKey: ctx.SelfKey, version: r.gateStateVersion}
	if val, ok := r.gateVarsCache[key]; ok {
		r.gateCtyMu.Unlock()
		return val, nil
	}
	r.gateCtyMu.Unlock()
	gates, err := r.buildGateVariablesCached(ctx)
	if err != nil {
		return cty.NilVal, err
	}
	val := objectOrEmpty(gates)
	r.gateCtyMu.Lock()
	r.gateVarsCache[key] = val
	r.gateCtyMu.Unlock()
	return val, nil
}

func (r *replayRun) buildGateVariablesCached(ctx EvalContext) (map[string]cty.Value, error) {
	if len(ctx.Gates) > len(r.gateAddrByName) {
		return r.eval.buildGateVariables(ctx)
	}
	bound := strings.TrimPrefix(ctx.BoundGate, "gate.")
	out := make(map[string]cty.Value, len(r.gateNames))
	for _, name := range r.gateNames {
		gateAddr := r.gateAddrByName[name]
		snapshots := ctx.Gates[gateAddr]
		if snapshots == nil {
			snapshots = ctx.Gates[name]
		}
		gate := r.gateDefs[gateAddr]
		if bound != "" && bound == name && ctx.SelfKey != "" {
			snapshot, ok := snapshots[ctx.SelfKey]
			if !ok {
				snapshot = GateSnapshot{}
			}
			val, err := r.cachedGateSnapshotCty(gate, gateAddr, ctx.SelfKey, snapshot)
			if err != nil {
				return nil, fmt.Errorf("replay: gate %q[%q]: %w", name, ctx.SelfKey, err)
			}
			out[name] = val
			continue
		}
		val, err := r.cachedGateInstancesCty(gate, gateAddr, snapshots)
		if err != nil {
			return nil, fmt.Errorf("replay: gate %q: %w", name, err)
		}
		out[name] = val
	}
	return out, nil
}

func (r *replayRun) cachedGateSnapshotCty(gate *compiledGate, gateAddr, key string, snapshot GateSnapshot) (cty.Value, error) {
	cacheKey := gateInstanceKey{gateAddr: gateAddr, key: key}
	r.gateCtyMu.Lock()
	defer r.gateCtyMu.Unlock()
	if val, ok := r.gateCtyCache[cacheKey]; ok {
		return val, nil
	}
	val, err := r.buildGateSnapshotCtyLocked(gate, gateAddr, key, snapshot)
	if err != nil {
		return cty.NilVal, err
	}
	r.gateCtyCache[cacheKey] = val
	return val, nil
}

func (r *replayRun) buildGateSnapshotCtyLocked(gate *compiledGate, gateAddr, key string, snapshot GateSnapshot) (cty.Value, error) {
	fieldCount := len(snapshot.Slots) + len(snapshot.Pins)
	if gate != nil {
		fieldCount = len(gate.merge) + len(gate.derived)
	}
	fields := make(map[string]cty.Value, fieldCount)
	if gate != nil {
		for _, name := range r.gateMergeNames[gateAddr] {
			state, ok := snapshot.Slots[name]
			if !ok {
				fields[name] = nullSlotCty(gate.merge[name].op)
				continue
			}
			val, err := r.cachedGateSlotCtyLocked(gateAddr, key, name, state)
			if err != nil {
				return cty.NilVal, fmt.Errorf("slot %q: %w", name, err)
			}
			fields[name] = val
		}
		for _, pin := range gate.derived {
			if value, ok := snapshot.Pins[pin.name]; ok {
				fields[pin.name] = pinToCty(value, snapshot.Conflict)
			} else {
				fields[pin.name] = cty.NullVal(cty.Bool)
			}
		}
	} else {
		for _, name := range sortedMapKeys(snapshot.Slots) {
			val, err := r.cachedGateSlotCtyLocked(gateAddr, key, name, snapshot.Slots[name])
			if err != nil {
				return cty.NilVal, fmt.Errorf("slot %q: %w", name, err)
			}
			fields[name] = val
		}
		for _, name := range sortedMapKeys(snapshot.Pins) {
			fields[name] = pinToCty(snapshot.Pins[name], snapshot.Conflict)
		}
	}
	return objectOrEmpty(fields), nil
}

func (r *replayRun) cachedGateSlotCtyLocked(gateAddr, key, slotName string, state gatedomain.SlotState) (cty.Value, error) {
	cacheKey := gateSlotCtyKey{gateAddr: gateAddr, key: key, slotName: slotName}
	if cached, ok := r.gateSlotCtyCache[cacheKey]; ok && sameSlotCtyState(cached.state, state) {
		return cached.val, nil
	}
	val, err := slotToCty(state)
	if err != nil {
		return cty.NilVal, err
	}
	r.gateSlotCtyCache[cacheKey] = cachedSlotCty{state: state, val: val}
	return val, nil
}

func (r *replayRun) cachedGateInstancesCty(gate *compiledGate, gateAddr string, snapshots map[string]GateSnapshot) (cty.Value, error) {
	r.gateCtyMu.Lock()
	defer r.gateCtyMu.Unlock()
	if val, ok := r.gateAllCtyCache[gateAddr]; ok {
		return val, nil
	}
	instances := make(map[string]cty.Value, len(snapshots))
	if len(snapshots) == 1 {
		for key, snapshot := range snapshots {
			val, err := r.buildGateSnapshotCtyLocked(gate, gateAddr, key, snapshot)
			if err != nil {
				return cty.NilVal, fmt.Errorf("gate %q[%q]: %w", gateAddr, key, err)
			}
			instances[key] = val
			r.gateCtyCache[gateInstanceKey{gateAddr: gateAddr, key: key}] = val
		}
	} else {
		for _, key := range sortedMapKeys(snapshots) {
			val, err := r.buildGateSnapshotCtyLocked(gate, gateAddr, key, snapshots[key])
			if err != nil {
				return cty.NilVal, fmt.Errorf("gate %q[%q]: %w", gateAddr, key, err)
			}
			instances[key] = val
			r.gateCtyCache[gateInstanceKey{gateAddr: gateAddr, key: key}] = val
		}
	}
	val := objectOrEmpty(instances)
	r.gateAllCtyCache[gateAddr] = val
	return val, nil
}

func (r *replayRun) registerWakeWaiter(key wakeWaitKey) chan struct{} {
	ch := make(chan struct{})
	r.mu.Lock()
	if existing, ok := r.wakeWaiters[key]; ok {
		close(existing)
	}
	r.wakeWaiters[key] = ch
	r.mu.Unlock()
	return ch
}

func (r *replayRun) removeWakeWaiter(key wakeWaitKey) {
	r.mu.Lock()
	delete(r.wakeWaiters, key)
	r.mu.Unlock()
}

func (r *replayRun) waitForWake(ctx context.Context, ch chan struct{}) error {
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *replayRun) appendWarning(warning string) {
	r.mu.Lock()
	r.warnings = append(r.warnings, warning)
	r.mu.Unlock()
}

func (r *replayRun) revokeAllActors(ctx context.Context, epoch uint64) error {
	r.mu.Lock()
	timeoutIDs := make([]string, 0, len(r.timeoutActors))
	for id := range r.timeoutActors {
		timeoutIDs = append(timeoutIDs, id)
	}
	reflexIDs := make([]string, 0, len(r.reflexActors))
	for id := range r.reflexActors {
		reflexIDs = append(reflexIDs, id)
	}
	r.mu.Unlock()
	slices.Sort(timeoutIDs)
	slices.Sort(reflexIDs)
	for _, id := range timeoutIDs {
		actor := r.timeoutH.GetOrCreate(id)
		_, err := actor.Revoke(ctx, actors.TimeoutRevokeReq{AuthzEpoch: epoch})
		if err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
			return err
		}
		r.setTimeoutPhase(id, timeoutdomain.PhaseRevoked)
	}
	for _, id := range reflexIDs {
		actor := r.reflexH.GetOrCreate(id)
		_, err := actor.OnRevoke(ctx, actors.ReflexRevokeReq{AuthzEpoch: epoch})
		if err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
			return err
		}
	}
	return nil
}

func (r *replayRun) drain(ctx context.Context) error {
	for {
		r.mu.Lock()
		r.drainSteps++
		steps := r.drainSteps
		r.mu.Unlock()
		if steps > r.cfg.MaxDrainSteps {
			return ErrMaxDrainStepsExceeded
		}
		if err := r.barrier.wait(ctx); err != nil {
			return err
		}
		if ev, ok := r.popInternalEvent(); ok {
			if r.isResolved() {
				continue
			}
			if err := r.processEvent(ctx, ev); err != nil {
				return err
			}
			continue
		}
		if rem, ok := r.sched.popDue(r.currentLogicalNow()); ok {
			if err := r.processReminder(ctx, rem); err != nil {
				return err
			}
			continue
		}
		return nil
	}
}

func (r *replayRun) processReminder(ctx context.Context, rem reminderEntry) error {
	switch rem.name {
	case actors.TimeoutDueReminder:
		return r.processTimeoutReminder(ctx, rem)
	case actors.ReflexRetryReminder:
		actor := r.reflexH.GetOrCreate(rem.actorID)
		err := actor.DispatchReminder(ctx, actors.ReflexRetryReminder)
		if err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
			return err
		}
		return r.barrier.wait(ctx)
	case actorrt.DefaultAckReminderName:
		return r.processAckReminder(ctx, rem)
	default:
		return fmt.Errorf("replay: unknown reminder %q", rem.name)
	}
}

func (r *replayRun) processTimeoutReminder(ctx context.Context, rem reminderEntry) error {
	meta := r.timeoutActorMeta(rem.actorID)
	actor := r.timeoutH.GetOrCreate(rem.actorID)
	token := r.dispatchToken("timeout", meta.addr, meta.key)
	pending := newPendingDispatch(token, "timeout", "", meta.addr, meta.key, nil)
	r.putPending(pending)
	effect, err := actor.OnTick(ctx, actors.TimeoutTickReq{
		TickGen:      rem.tickGen,
		LogicalNow:   r.currentLogicalNow(),
		DownstreamID: token,
		OperationID:  token,
	})
	if err != nil {
		r.deletePending(token)
		pending.closeRouting()
		return err
	}
	state, stateErr := r.readTimeoutState(ctx, rem.actorID)
	if stateErr != nil {
		r.deletePending(token)
		pending.closeRouting()
		return stateErr
	}
	r.setTimeoutPhase(rem.actorID, state.Phase)
	snapshots := r.snapshotGates()
	if effect.Kind == timeoutdomain.EffectExpire {
		candidates, candErr := r.timeoutCandidates(meta.addr, meta.key, state.FireCount, snapshots)
		if candErr != nil {
			r.deletePending(token)
			pending.closeRouting()
			return candErr
		}
		pending.candidates = candidates
		pending.snapshots = snapshots
	} else {
		r.deletePending(token)
	}
	pending.closeRouting()
	if err := r.flushDeferredOutbox(ctx); err != nil {
		return err
	}
	if err := r.barrier.wait(ctx); err != nil {
		return err
	}
	return nil
}

func (r *replayRun) timeoutCandidates(timeoutAddr, key string, fireCount uint64, snapshots map[string]map[string]GateSnapshot) ([]reflexTrigger, error) {
	sourceExpr := timeoutAddr + ".expired"
	edgeKey := timeoutAddr + ".expired#" + strconv.FormatUint(fireCount, 10)
	eventID := fmt.Sprintf("timeout:%s:%s:%d", timeoutAddr, key, fireCount)
	eventMap := map[string]any{"observed_at": r.currentLogicalNow().UTC().Format(time.RFC3339Nano)}
	eventVal, err := eventToCty(eventMap)
	if err != nil {
		return nil, err
	}
	var out []reflexTrigger
	for _, node := range r.reflexByOn[normalizeExpr(sourceExpr)] {
		bound := r.reflexBounds[node.Address]
		evalCtx := EvalContext{SelfKey: key, BoundGate: bound, Gates: snapshots}
		_, digests, err := r.evalReflexRequireCached(node.Address, evalCtx, eventVal)
		if err != nil {
			return nil, err
		}
		out = append(out, reflexTrigger{
			reflexAddr:      node.Address,
			key:             key,
			eventID:         eventID,
			edgeKey:         edgeKey,
			triggerSeq:      fireCount,
			expectedDigests: digests,
			eventMap:        eventMap,
			eventVal:        eventVal,
			boundGate:       bound,
		})
	}
	return out, nil
}

func (r *replayRun) processAckReminder(ctx context.Context, rem reminderEntry) error {
	var err error
	switch rem.actorType {
	case "gate":
		actor := r.gateH.GetOrCreate(rem.actorID)
		err = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
	case "timeout":
		actor := r.timeoutH.GetOrCreate(rem.actorID)
		err = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
	case "reflex":
		actor := r.reflexH.GetOrCreate(rem.actorID)
		err = actor.DispatchReminder(ctx, actorrt.DefaultAckReminderName)
	default:
		return fmt.Errorf("replay: unknown reminder actor type %q", rem.actorType)
	}
	if err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
		return err
	}
	return r.barrier.wait(ctx)
}

func (r *replayRun) popInternalEvent() (*protocol.EventEnvelope, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.internalEvents) == 0 {
		return nil, false
	}
	ev := r.internalEvents[0]
	r.internalEvents = r.internalEvents[1:]
	return ev, true
}

func (r *replayRun) putPending(p *pendingDispatch) {
	r.mu.Lock()
	r.pending[p.token] = p
	r.mu.Unlock()
}

func (r *replayRun) deletePending(token string) {
	r.mu.Lock()
	delete(r.pending, token)
	r.mu.Unlock()
}

func (r *replayRun) dispatchToken(kind, addr, key string) string {
	return compositeID("dispatch", kind, addr, key)
}

func (r *replayRun) getOrCreateGateActor(actorID, addr, key string) (*gategen.GateActor, gateActorMeta) {
	r.mu.Lock()
	if _, ok := r.gateActors[actorID]; !ok {
		r.gateActors[actorID] = &gateActorMeta{addr: addr, key: key}
	}
	r.mu.Unlock()
	return r.gateH.GetOrCreate(actorID), gateActorMeta{addr: addr, key: key}
}

func (r *replayRun) getOrCreateTimeoutActor(actorID, addr, key string) (*timeoutgen.TimeoutActor, timeoutActorMeta) {
	r.mu.Lock()
	if _, ok := r.timeoutActors[actorID]; !ok {
		r.timeoutActors[actorID] = &timeoutActorMeta{addr: addr, key: key}
	}
	r.mu.Unlock()
	return r.timeoutH.GetOrCreate(actorID), timeoutActorMeta{addr: addr, key: key}
}

func (r *replayRun) getOrCreateReflexActor(actorID, addr, key, operationID string) (*reflexgen.ReflexActor, reflexActorMeta) {
	r.mu.Lock()
	if _, ok := r.reflexActors[actorID]; !ok {
		r.reflexActors[actorID] = &reflexActorMeta{addr: addr, key: key, operationID: operationID}
		r.reflexOrder = append(r.reflexOrder, actorID)
	}
	r.mu.Unlock()
	return r.reflexH.GetOrCreate(actorID), reflexActorMeta{addr: addr, key: key, operationID: operationID}
}

func (r *replayRun) timeoutActorMeta(actorID string) timeoutActorMeta {
	r.mu.Lock()
	defer r.mu.Unlock()
	if meta, ok := r.timeoutActors[actorID]; ok {
		return *meta
	}
	return timeoutActorMeta{}
}

func (r *replayRun) timeoutPhase(actorID string) timeoutdomain.TimeoutPhase {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.timeoutPhases[actorID]
}

func (r *replayRun) setTimeoutPhase(actorID string, phase timeoutdomain.TimeoutPhase) {
	r.mu.Lock()
	r.timeoutPhases[actorID] = phase
	r.mu.Unlock()
}

func (r *replayRun) syncTimeoutPhase(ctx context.Context, actorID string) error {
	state, err := r.readTimeoutState(ctx, actorID)
	if err != nil {
		return err
	}
	r.setTimeoutPhase(actorID, state.Phase)
	return nil
}

func (r *replayRun) incrementRisingCount(gateAddr, pin string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := gatePinKey{gateAddr: gateAddr, pin: pin}
	r.risingCounts[key]++
	return r.risingCounts[key]
}

func (r *replayRun) setGateState(addr, key string, state gatedomain.GateState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	byKey := r.gateStates[addr]
	if byKey == nil {
		byKey = make(map[string]gatedomain.GateState)
		r.gateStates[addr] = byKey
	}
	byKey[key] = state
	next := maps.Clone(r.gateSnapshots)
	if next == nil {
		next = make(map[string]map[string]GateSnapshot, 1)
	}
	instances := maps.Clone(r.gateSnapshots[addr])
	if instances == nil {
		instances = make(map[string]GateSnapshot, 1)
	}
	instances[key] = gateSnapshotFromState(state)
	next[addr] = instances
	r.gateSnapshots = next
	r.gateCtyMu.Lock()
	r.gateStateVersion++
	delete(r.gateCtyCache, gateInstanceKey{gateAddr: addr, key: key})
	delete(r.gateAllCtyCache, addr)
	r.gateCtyMu.Unlock()
}

func sameSlotCtyState(left, right gatedomain.SlotState) bool {
	if left.Conflict || right.Conflict {
		return left.Conflict == right.Conflict
	}
	if left.Op != right.Op || left.HasRev != right.HasRev {
		return false
	}
	if (left.TimeVal == nil) != (right.TimeVal == nil) {
		return false
	}
	if left.TimeVal != nil && !left.TimeVal.Equal(*right.TimeVal) {
		return false
	}
	if (left.NumVal == nil) != (right.NumVal == nil) {
		return false
	}
	if left.NumVal != nil && *left.NumVal != *right.NumVal {
		return false
	}
	return slices.Equal(left.SetVal, right.SetVal) && bytes.Equal(left.ValueJSON, right.ValueJSON)
}

func (r *replayRun) snapshotGates() map[string]map[string]GateSnapshot {
	r.mu.Lock()
	out := r.gateSnapshots
	r.mu.Unlock()
	return out
}

func gateSnapshotFromState(state gatedomain.GateState) GateSnapshot {
	return GateSnapshot{Slots: state.Slots, Pins: state.Pins, Conflict: state.Conflict}
}

func (r *replayRun) readGateState(ctx context.Context, actorID string) (gatedomain.GateState, error) {
	var state gatedomain.GateState
	err := r.gateH.State(actorID).Get(ctx, gategen.KeyGateDomainState, &state)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return gatedomain.GateState{}, nil
	}
	return state, err
}

func (r *replayRun) readTimeoutState(ctx context.Context, actorID string) (timeoutdomain.TimeoutState, error) {
	var state timeoutdomain.TimeoutState
	err := r.timeoutH.State(actorID).Get(ctx, timeoutgen.KeyTimeoutDomainState, &state)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return timeoutdomain.TimeoutState{}, nil
	}
	return state, err
}

func (r *replayRun) findReflexNode(addr string) (lang.PlanExternalNode, bool) {
	node, ok := r.reflexByAddr[addr]
	return node, ok
}

func boundGateForReflex(gates []lang.PlanGateNode, node lang.PlanExternalNode) string {
	var exprs []string
	if node.Require != nil {
		exprs = append(exprs, node.Require.Condition)
		exprs = append(exprs, node.Require.Unchanged...)
	}
	exprs = append(exprs, node.OnExpr, node.WhenExpr)
	attrNames := make([]string, 0, len(node.Attrs))
	for name := range node.Attrs {
		attrNames = append(attrNames, name)
	}
	slices.Sort(attrNames)
	for _, name := range attrNames {
		exprs = append(exprs, node.Attrs[name])
	}
	for _, expr := range exprs {
		for _, gate := range gates {
			addr := planGateAddress(gate)
			if strings.Contains(expr, addr) || strings.Contains(expr, "gate."+gate.Name) {
				return addr
			}
		}
	}
	return ""
}

func timeoutGateRef(gates []lang.PlanGateNode, node lang.PlanTimeoutNode) string {
	for _, gate := range gates {
		addr := planGateAddress(gate)
		if strings.Contains(node.WhileExpr, addr) || strings.Contains(node.WhileExpr, "gate."+gate.Name) {
			return addr
		}
	}
	return ""
}

func (r *replayRun) providerName(address string) string {
	if name, ok := r.providers[address]; ok {
		return name
	}
	return strings.TrimPrefix(address, "provider.")
}

func (r *replayRun) buildReport(ctx context.Context) ReplayReport {
	report := emptyReplayReport(r.cfg.Plan)
	r.mu.Lock()
	report.UnitStatus = r.unitStatus
	report.RetireReason = r.retireReason
	report.EventsProcessed = r.eventsProcessed
	report.TicksProcessed = r.ticksProcessed
	report.Warnings = slices.Clone(r.warnings)
	if report.Warnings == nil {
		report.Warnings = []string{}
	}
	for addr, byKey := range r.gateStates {
		instances := make(map[string]gatedomain.GateState, len(byKey))
		for key, state := range byKey {
			instances[key] = state.Clone()
		}
		report.GateStates[addr] = instances
	}
	for id, meta := range r.timeoutActors {
		if report.TimeoutPhases[meta.addr] == nil {
			report.TimeoutPhases[meta.addr] = make(map[string]timeoutdomain.TimeoutPhase)
		}
		report.TimeoutPhases[meta.addr][meta.key] = r.timeoutPhases[id]
	}
	reflexMetas := make(map[string]reflexActorMeta, len(r.reflexActors))
	for id, meta := range r.reflexActors {
		reflexMetas[id] = *meta
	}
	reflexOrder := slices.Clone(r.reflexOrder)
	r.mu.Unlock()

	for _, id := range reflexOrder {
		meta := reflexMetas[id]
		var persisted reflexgen.PersistedReflexDomain
		err := r.reflexH.State(id).Get(ctx, reflexgen.KeyReflexDomainState, &persisted)
		if err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
			continue
		}
		if report.ReflexPhases[meta.addr] == nil {
			report.ReflexPhases[meta.addr] = make(map[string]reflexdomain.ReflexPhase)
		}
		report.ReflexPhases[meta.addr][meta.key] = persisted.State.Phase
	}

	report.Actions = r.runner.Recorded()
	if report.Actions == nil {
		report.Actions = []RecordedAction{}
	}
	slices.SortStableFunc(report.Actions, func(a, b RecordedAction) int {
		return strings.Compare(a.OperationID, b.OperationID)
	})
	return report
}

func canonicalEventSource(ev *protocol.EventEnvelope) string {
	if ev.SignalType == "signal" || ev.SignalType == "reflex" || ev.SignalType == "judge" || ev.SignalType == "task" {
		if strings.HasPrefix(ev.SignalName, ev.SignalType+".") {
			return ev.SignalName
		}
		return ev.SignalType + "." + ev.SignalName
	}
	return "signal." + ev.SignalType + "." + ev.SignalName
}

type eventCtyCacheKey struct {
	eventID     string
	signalType  string
	signalName  string
	resourceKey string
	observedAt  string
	occurredAt  string
	payload     string
}

const eventCtyCacheLimit = 256

var replayEventCtyCache = struct {
	mu      sync.Mutex
	entries map[eventCtyCacheKey]cty.Value
	order   []eventCtyCacheKey
}{entries: make(map[eventCtyCacheKey]cty.Value)}

func eventCty(ev *protocol.EventEnvelope) (cty.Value, error) {
	key := eventCtyKey(ev)
	replayEventCtyCache.mu.Lock()
	if val, ok := replayEventCtyCache.entries[key]; ok {
		replayEventCtyCache.mu.Unlock()
		return val, nil
	}
	replayEventCtyCache.mu.Unlock()
	val, err := buildEventCty(ev)
	if err != nil {
		return cty.NilVal, err
	}
	replayEventCtyCache.mu.Lock()
	if _, exists := replayEventCtyCache.entries[key]; !exists {
		if len(replayEventCtyCache.order) >= eventCtyCacheLimit {
			oldest := replayEventCtyCache.order[0]
			delete(replayEventCtyCache.entries, oldest)
			replayEventCtyCache.order = replayEventCtyCache.order[1:]
		}
		replayEventCtyCache.entries[key] = val
		replayEventCtyCache.order = append(replayEventCtyCache.order, key)
	}
	replayEventCtyCache.mu.Unlock()
	return val, nil
}

func eventCtyKey(ev *protocol.EventEnvelope) eventCtyCacheKey {
	occurredAt := ""
	if ev.OccurredAt != nil {
		occurredAt = ev.OccurredAt.UTC().Format(time.RFC3339Nano)
	}
	return eventCtyCacheKey{
		eventID:     ev.EventID,
		signalType:  ev.SignalType,
		signalName:  ev.SignalName,
		resourceKey: ev.ResourceKey,
		observedAt:  ev.ObservedAt.UTC().Format(time.RFC3339Nano),
		occurredAt:  occurredAt,
		payload:     string(ev.Payload),
	}
}

func buildEventCty(ev *protocol.EventEnvelope) (cty.Value, error) {
	fields := make(map[string]cty.Value, 12)
	if len(ev.Payload) != 0 {
		var payload map[string]any
		decoder := json.NewDecoder(bytes.NewReader(ev.Payload))
		decoder.UseNumber()
		if err := decoder.Decode(&payload); err != nil {
			return cty.NilVal, fmt.Errorf("replay: event %q payload must be a JSON object: %w", ev.EventID, err)
		}
		if containsIngestedAt(payload) {
			stripped, _ := stripIngestedAt(payload).(map[string]any)
			payload = stripped
		}
		var firstErrKey string
		var firstErr error
		for key, item := range payload {
			val, err := toCtyValue(item)
			if err != nil {
				if firstErr == nil || key < firstErrKey {
					firstErrKey, firstErr = key, err
				}
				continue
			}
			fields[key] = val
		}
		if firstErr != nil {
			return cty.NilVal, fmt.Errorf("replay: event %q payload field %q: %w", ev.EventID, firstErrKey, firstErr)
		}
	}
	fields["event_id"] = cty.StringVal(ev.EventID)
	fields["signal_type"] = cty.StringVal(ev.SignalType)
	fields["signal_name"] = cty.StringVal(ev.SignalName)
	fields["resource_key"] = cty.StringVal(ev.ResourceKey)
	fields["observed_at"] = cty.StringVal(ev.ObservedAt.UTC().Format(time.RFC3339Nano))
	if ev.OccurredAt != nil {
		if _, ok := fields["occurred_at"]; !ok {
			fields["occurred_at"] = cty.StringVal(ev.OccurredAt.UTC().Format(time.RFC3339Nano))
		}
	}
	return cty.ObjectVal(fields), nil
}

func containsIngestedAt(value any) bool {
	switch typed := value.(type) {
	case map[string]any:
		if _, ok := typed["ingested_at"]; ok {
			return true
		}
		for _, item := range typed {
			if containsIngestedAt(item) {
				return true
			}
		}
	case map[string]string:
		if _, ok := typed["ingested_at"]; ok {
			return true
		}
	case []any:
		for _, item := range typed {
			if containsIngestedAt(item) {
				return true
			}
		}
	}
	return false
}

func normalizeExpr(expr string) string {
	for _, r := range expr {
		if unicode.IsSpace(r) {
			return strings.Join(strings.Fields(expr), "")
		}
	}
	return expr
}

func planGateAddress(node lang.PlanGateNode) string {
	if strings.TrimSpace(node.Address) != "" {
		return node.Address
	}
	return "gate." + node.Name
}

func sortedGateNodes(nodes []lang.PlanGateNode) []lang.PlanGateNode {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b lang.PlanGateNode) int {
		return strings.Compare(planGateAddress(a), planGateAddress(b))
	})
	return out
}

func sortedTimeoutNodes(nodes []lang.PlanTimeoutNode) []lang.PlanTimeoutNode {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b lang.PlanTimeoutNode) int {
		return strings.Compare(a.Address, b.Address)
	})
	return out
}

func sortedReflexNodes(nodes []lang.PlanExternalNode) []lang.PlanExternalNode {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b lang.PlanExternalNode) int {
		return strings.Compare(a.Address, b.Address)
	})
	return out
}

func compositeID(parts ...string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(strconv.Itoa(len(part)))
		b.WriteByte(':')
		b.WriteString(part)
	}
	return b.String()
}

func deterministicOperationID(planRevision, reflexAddr, key, edgeKey string, triggerSeq uint64) string {
	preimage := strings.Join([]string{
		planRevision,
		reflexAddr,
		key,
		edgeKey,
		strconv.FormatUint(triggerSeq, 10),
	}, "|")
	sum := sha256.Sum256([]byte(preimage))
	return hex.EncodeToString(sum[:])
}

func (p *pendingDispatch) closeRouting() {
	p.routingOnce.Do(func() { close(p.routingDone) })
}

func newPendingDispatch(token, sourceType, gateAddr, timeoutAddr, key string, evMap map[string]any) *pendingDispatch {
	return &pendingDispatch{
		token:       token,
		sourceType:  sourceType,
		gateAddr:    gateAddr,
		timeoutAddr: timeoutAddr,
		key:         key,
		eventMap:    evMap,
		routingDone: make(chan struct{}),
	}
}

type routingPublisher struct {
	run *replayRun
	bus *relay.InMemoryBus
}

var _ protocol.Publisher = (*routingPublisher)(nil)

func (p *routingPublisher) PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error {
	if env.SourceActorType == "gate" || env.SourceActorType == "timeout" {
		p.run.deferOutbox(env)
		return nil
	}
	return p.publishOutboxNow(ctx, env)
}

func (p *routingPublisher) publishOutboxNow(ctx context.Context, env protocol.OutboxEnvelope) error {
	cloned := env
	payload, err := injectOutboxFields(env.Payload, env)
	if err != nil {
		return err
	}
	cloned.Payload = payload
	key := outboxKey{actorType: cloned.SourceActorType, actorID: cloned.SourceActorID, seq: cloned.Seq}
	p.run.mu.Lock()
	if _, exists := p.run.publishedOutbox[key]; exists {
		p.run.mu.Unlock()
		return nil
	}
	p.run.publishedOutbox[key] = struct{}{}
	p.run.mu.Unlock()
	p.run.barrier.add()
	if err := p.bus.PublishOutbox(ctx, cloned); err != nil {
		p.run.mu.Lock()
		delete(p.run.publishedOutbox, key)
		p.run.mu.Unlock()
		p.run.barrier.done()
		return err
	}
	return nil
}

func (r *replayRun) deferOutbox(env protocol.OutboxEnvelope) {
	r.outboxMu.Lock()
	r.deferredOutbox = append(r.deferredOutbox, env)
	r.outboxMu.Unlock()
}

func (r *replayRun) flushDeferredOutbox(ctx context.Context) error {
	r.outboxMu.Lock()
	pending := r.deferredOutbox
	r.deferredOutbox = nil
	r.outboxMu.Unlock()
	for _, env := range pending {
		if err := r.pub.publishOutboxNow(ctx, env); err != nil {
			return err
		}
	}
	return nil
}

func injectOutboxFields(payload []byte, env protocol.OutboxEnvelope) ([]byte, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		if len(payload) != 0 {
			return nil, errors.New("replay: outbox payload must be a JSON object")
		}
		trimmed = []byte("{}")
	}
	if trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, errors.New("replay: outbox payload must be a JSON object")
	}
	inner := bytes.TrimSpace(trimmed[1 : len(trimmed)-1])
	out := make([]byte, 0, len(trimmed)+160)
	out = append(out, '{')
	if len(inner) != 0 {
		out = append(out, inner...)
		out = append(out, ',')
	}
	out = appendJSONField(out, "source_actor_id", env.SourceActorID)
	out = append(out, ',')
	out = appendJSONField(out, "source_actor_type", env.SourceActorType)
	out = append(out, ',')
	out = appendJSONField(out, "boundary", string(env.Boundary))
	out = append(out, ',')
	out = appendJSONField(out, "operation_id", env.OperationID)
	out = append(out, '}')
	return out, nil
}

func appendJSONField(dst []byte, name, value string) []byte {
	dst = appendJSONString(dst, name)
	dst = append(dst, ':')
	return appendJSONString(dst, value)
}

func appendJSONString(dst []byte, value string) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(value); i++ {
		char := value[i]
		switch char {
		case '"', '\\':
			dst = append(dst, '\\', char)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if char < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[char>>4], hexDigits[char&0x0f])
			} else {
				dst = append(dst, char)
			}
		}
	}
	return append(dst, '"')
}

func (p *routingPublisher) PublishWake(ctx context.Context, env protocol.WakeEnvelope) error {
	p.run.barrier.add()
	if err := p.bus.PublishWake(ctx, env); err != nil {
		p.run.barrier.done()
		return err
	}
	return nil
}

type replayInvoker struct {
	run *replayRun
}

var _ relay.ActorInvoker = (*replayInvoker)(nil)

func (i *replayInvoker) InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error) {
	if actorType == "reflex" && method == "EvaluateAndDispatch" && i.run.isPendingToken(actorID) {
		if err := i.run.handleDispatchToken(ctx, actorID); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if actorType == "gate" && actorID == "downstream" && method == "ApplyEvent" {
		if err := i.run.handleReflexDownstream(ctx, jsonPayload); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if method == relay.AckOutboxMethod {
		return i.run.handleAckOutbox(ctx, actorType, actorID, jsonPayload)
	}
	if method == "RunStep" || method == "RearmRepeat" {
		return i.run.handleWake(ctx, actorType, actorID, method, jsonPayload)
	}
	return i.run.invokeRealActor(ctx, actorType, actorID, method, jsonPayload)
}

func (r *replayRun) isPendingToken(token string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.pending[token]
	return ok
}

func (r *replayRun) invokeRealActor(ctx context.Context, actorType, actorID, method string, payload []byte) ([]byte, error) {
	switch actorType {
	case "gate":
		return r.gateH.GetOrCreate(actorID).Invoke(ctx, method, payload)
	case "timeout":
		return r.timeoutH.GetOrCreate(actorID).Invoke(ctx, method, payload)
	case "reflex":
		return r.reflexH.GetOrCreate(actorID).Invoke(ctx, method, payload)
	default:
		return nil, fmt.Errorf("replay: unknown actor type %q", actorType)
	}
}

func (r *replayRun) handleDispatchToken(ctx context.Context, token string) error {
	r.mu.Lock()
	pending := r.pending[token]
	resolved := r.unitStatus == UnitResolved
	r.mu.Unlock()
	if pending == nil {
		return nil
	}
	select {
	case <-pending.routingDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	r.deletePending(token)
	if resolved || r.isResolved() {
		return nil
	}
	for _, trigger := range pending.candidates {
		if err := r.dispatchReflex(ctx, trigger, pending.snapshots); err != nil {
			return err
		}
	}
	return nil
}

func (r *replayRun) handleReflexDownstream(ctx context.Context, payload []byte) error {
	var fields struct {
		SourceActorID string `json:"source_actor_id"`
	}
	if err := json.Unmarshal(payload, &fields); err != nil {
		return fmt.Errorf("replay: reflex downstream payload: %w", err)
	}
	sourceID := fields.SourceActorID
	if strings.TrimSpace(sourceID) == "" {
		return errors.New("replay: reflex downstream payload missing source_actor_id")
	}
	r.mu.Lock()
	meta, ok := r.reflexActors[sourceID]
	now := r.logicalNow
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("replay: unknown reflex source actor %q", sourceID)
	}
	eventID := "reflex.succeeded:" + sourceID
	synthetic := &protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now.UTC(),
		SignalType:   "reflex",
		SignalName:   meta.addr + ".succeeded",
		ResourceKey:  meta.key,
		Payload:      []byte(`{"event_kind":"reflex.succeeded"}`),
	}
	r.mu.Lock()
	r.internalEvents = append(r.internalEvents, synthetic)
	r.mu.Unlock()
	return nil
}

func (r *replayRun) handleAckOutbox(ctx context.Context, actorType, actorID string, payload []byte) ([]byte, error) {
	var req relay.AckOutboxRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, err
	}
	result, err := r.invokeRealActor(ctx, actorType, actorID, relay.AckOutboxMethod, payload)
	key := outboxKey{actorType: actorType, actorID: actorID, seq: req.Seq}
	r.mu.Lock()
	delete(r.publishedOutbox, key)
	r.mu.Unlock()
	r.barrier.done()
	return result, err
}

func (r *replayRun) handleWake(ctx context.Context, actorType, actorID, method string, payload []byte) ([]byte, error) {
	var result []byte
	var err error
	if method == "RunStep" {
		result, err = r.invokeRealActor(ctx, actorType, actorID, method, payload)
		if errors.Is(err, actorrt.ErrPreconditionFailed) {
			err = nil
		}
		r.signalWake(wakeWaitKey{actorType: actorType, actorID: actorID, method: method})
	} else {
		result, err = r.invokeRealActor(ctx, actorType, actorID, method, payload)
		if errors.Is(err, actorrt.ErrPreconditionFailed) {
			err = nil
		}
	}
	r.barrier.done()
	return result, err
}

func (r *replayRun) signalWake(key wakeWaitKey) {
	r.mu.Lock()
	ch, ok := r.wakeWaiters[key]
	if ok {
		delete(r.wakeWaiters, key)
	}
	r.mu.Unlock()
	if ok {
		close(ch)
	}
}

type recordingRunner struct {
	inner spi.ActionRunner
	mu    sync.Mutex
	audit []RecordedAction
	meta  map[string]RecordedAction
	execs map[string]int
}

func (r *recordingRunner) Kind() string { return r.inner.Kind() }

func (r *recordingRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	receipt, err := r.inner.Execute(ctx, req)
	r.mu.Lock()
	if r.execs == nil {
		r.execs = make(map[string]int)
	}
	attempt := r.execs[req.Causal.OperationID] + 1
	r.execs[req.Causal.OperationID] = attempt
	status := receipt.Status
	errorMessage := receipt.ErrorMessage
	if status == "" {
		if err != nil {
			status = spi.ActionStatusUnknown
			errorMessage = err.Error()
		} else {
			status = spi.ActionStatusSucceeded
		}
	}
	entry := RecordedAction{
		OperationID:  req.Causal.OperationID,
		Provider:     req.Provider,
		ActionType:   req.ActionType,
		Idempotency:  req.Idempotency,
		Execution:    req.Execution,
		Attempt:      attempt,
		IsReconcile:  false,
		PayloadJSON:  bytes.Clone(req.PayloadJSON),
		Status:       status,
		RemoteRef:    receipt.RemoteRef,
		ErrorMessage: errorMessage,
	}
	r.audit = append(r.audit, cloneRecordedAction(entry))
	if r.meta == nil {
		r.meta = make(map[string]RecordedAction)
	}
	r.meta[req.Causal.OperationID] = entry
	r.mu.Unlock()
	return receipt, err
}

func (r *recordingRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	receipt, err := r.inner.Reconcile(ctx, operationID, remoteRef)
	r.mu.Lock()
	base := r.meta[operationID]
	status := receipt.Status
	errorMessage := receipt.ErrorMessage
	if status == "" {
		if err != nil {
			status = spi.ActionStatusUnknown
			errorMessage = err.Error()
		} else {
			status = spi.ActionStatusSucceeded
		}
	}
	resolvedRemote := receipt.RemoteRef
	if resolvedRemote == "" {
		resolvedRemote = remoteRef
	}
	entry := RecordedAction{
		OperationID:  operationID,
		Provider:     base.Provider,
		ActionType:   base.ActionType,
		Idempotency:  base.Idempotency,
		Execution:    base.Execution,
		Attempt:      0,
		IsReconcile:  true,
		PayloadJSON:  bytes.Clone(base.PayloadJSON),
		Status:       status,
		RemoteRef:    resolvedRemote,
		ErrorMessage: errorMessage,
	}
	r.audit = append(r.audit, cloneRecordedAction(entry))
	r.mu.Unlock()
	return receipt, err
}

func (r *recordingRunner) Recorded() []RecordedAction {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]RecordedAction, len(r.audit))
	for i, action := range r.audit {
		out[i] = cloneRecordedAction(action)
	}
	return out
}

type reminderKey struct {
	actorType string
	actorID   string
	name      string
}

type reminderEntry struct {
	key       reminderKey
	dueAt     time.Time
	ttl       time.Duration
	tickGen   uint64
	actorType string
	actorID   string
	name      string
}

type logicalReminderScheduler struct {
	run     *replayRun
	mu      sync.Mutex
	entries map[reminderKey]reminderEntry
}

var _ actorrt.ReminderScheduler = (*logicalReminderScheduler)(nil)

func (s *logicalReminderScheduler) Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dueAt := s.run.currentLogicalNow().Add(ttl)
	var tickGen uint64
	if name == actors.TimeoutDueReminder {
		var state timeoutdomain.TimeoutState
		err := s.run.timeoutH.State(actorID).Get(ctx, timeoutgen.KeyTimeoutDomainState, &state)
		if err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
			return err
		}
		if err == nil {
			tickGen = state.Generation
			if state.NextFireAt != nil {
				dueAt = state.NextFireAt.UTC()
			}
		}
	}
	key := reminderKey{actorType: actorType, actorID: actorID, name: name}
	entry := reminderEntry{key: key, dueAt: dueAt, ttl: ttl, tickGen: tickGen, actorType: actorType, actorID: actorID, name: name}
	s.mu.Lock()
	s.entries[key] = entry
	s.mu.Unlock()
	return nil
}

func (s *logicalReminderScheduler) Cancel(ctx context.Context, actorType, actorID, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := reminderKey{actorType: actorType, actorID: actorID, name: name}
	s.mu.Lock()
	delete(s.entries, key)
	s.mu.Unlock()
	return nil
}

func (s *logicalReminderScheduler) popDue(now time.Time) (reminderEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var selected reminderEntry
	found := false
	for _, entry := range s.entries {
		if entry.dueAt.After(now) {
			continue
		}
		if !found || reminderBefore(entry, selected) {
			selected = entry
			found = true
		}
	}
	if !found {
		return reminderEntry{}, false
	}
	delete(s.entries, selected.key)
	return selected, true
}

func reminderBefore(a, b reminderEntry) bool {
	if !a.dueAt.Equal(b.dueAt) {
		return a.dueAt.Before(b.dueAt)
	}
	if a.actorType != b.actorType {
		return a.actorType < b.actorType
	}
	if a.actorID != b.actorID {
		return a.actorID < b.actorID
	}
	return a.name < b.name
}

type inflightBarrier struct {
	mu      sync.Mutex
	n       int
	waiters []chan struct{}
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
