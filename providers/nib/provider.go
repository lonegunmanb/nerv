package nibprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	// ProviderName is the canonical provider name.
	ProviderName = "nib"
	// SignalTaskEvent observes nib task events with storm immunity.
	SignalTaskEvent = "nib_task_event"
	// SignalWorkerEvent observes nib worker lifecycle and queue changes.
	SignalWorkerEvent = "nib_worker_event"
	// ReflexRunTask offloads a generic task through the nib adapter.
	ReflexRunTask = "nib_run_task"
	// ReflexEmergencyAlert delivers a local emergency webhook alert.
	ReflexEmergencyAlert = "nib_emergency_alert"

	defaultMaxDiagDepth     = 1
	defaultCursorCapacity   = 4096
	recoveryPolicyManual    = "manual"
	recoveryPolicyAutomatic = "automatic"
)

var (
	// ErrDiagDepthExceeded blocks recursive diagnostic storms.
	ErrDiagDepthExceeded = errors.New("nib: diagnostic depth exceeded")
	// ErrInvalidRecoveryPolicy rejects recovery policies outside manual/automatic.
	ErrInvalidRecoveryPolicy = errors.New("nib: invalid recovery_policy")
)

// Provider exposes the nib introspection signals and escape-hatch reflexes.
type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

// NewProvider returns a nib provider ready for registration.
func NewProvider() *Provider { return &Provider{} }

// Name returns the canonical provider name.
func (*Provider) Name() string { return ProviderName }

// Schemas returns the nib block schemas.
func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		taskEventSignalSchema(),
		workerEventSignalSchema(),
		runTaskReflexSchema(),
		emergencyAlertReflexSchema(),
		goEvalTaskSchema(),
		rustEvalTaskSchema(),
	}
}

func taskEventSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  ProviderName,
		TypeName:  SignalTaskEvent,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"base_url":       {Name: "base_url", Type: cty.String, Required: true},
			"token_ref":      {Name: "token_ref", Type: cty.String, SecretRef: true},
			"namespace":      {Name: "namespace", Type: cty.String},
			"max_diag_depth": {Name: "max_diag_depth", Type: cty.Number},
		},
		Outputs: map[string]cty.Type{
			"task_id":           cty.String,
			"status":            cty.String,
			"waiting_human_sec": cty.Number,
			"diag_depth":        cty.Number,
			"diag_immune":       cty.Bool,
		},
	}
}

func workerEventSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  ProviderName,
		TypeName:  SignalWorkerEvent,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"base_url":  {Name: "base_url", Type: cty.String, Required: true},
			"token_ref": {Name: "token_ref", Type: cty.String, SecretRef: true},
		},
		Outputs: map[string]cty.Type{
			"worker_id":         cty.String,
			"status":            cty.String,
			"queue_depth":       cty.Number,
			"last_heartbeat_at": cty.String,
		},
	}
}

func runTaskReflexSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    ProviderName,
		TypeName:    ReflexRunTask,
		Execution:   plugin.ExecutionComplexOffload,
		Idempotency: plugin.IdempotencyNonReplayable,
		Attributes: map[string]plugin.AttrSchema{
			"executor":          {Name: "executor", Type: cty.String, Required: true},
			"priority":          {Name: "priority", Type: cty.Number},
			"resources":         {Name: "resources", Type: cty.Map(cty.String)},
			"inputs":            {Name: "inputs", Type: cty.Map(cty.String)},
			"secret_refs":       {Name: "secret_refs", Type: cty.List(cty.String)},
			"payload":           {Name: "payload", Type: cty.String},
			"recovery_policy":   {Name: "recovery_policy", Type: cty.String},
			"parent_diag_depth": {Name: "parent_diag_depth", Type: cty.Number},
			"max_diag_depth":    {Name: "max_diag_depth", Type: cty.Number},
		},
	}
}

func emergencyAlertReflexSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    ProviderName,
		TypeName:    ReflexEmergencyAlert,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyIdempotent,
		Attributes: map[string]plugin.AttrSchema{
			"webhook_url": {Name: "webhook_url", Type: cty.String, Required: true},
			"token_ref":   {Name: "token_ref", Type: cty.String, SecretRef: true},
			"severity":    {Name: "severity", Type: cty.String, Required: true},
			"summary":     {Name: "summary", Type: cty.String, Required: true},
			"detail":      {Name: "detail", Type: cty.String},
		},
	}
}

// NewPoller builds one of the two pure-network introspection pollers.
func (*Provider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	switch spec.SignalType {
	case SignalTaskEvent:
		return newTaskEventPoller(spec, deps)
	case SignalWorkerEvent:
		return newWorkerEventPoller(spec, deps)
	default:
		return nil, fmt.Errorf("nib: unsupported signal type %q", spec.SignalType)
	}
}

// NewActionHandler builds the task escape hatch or local emergency alert.
func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	switch actionType {
	case ReflexRunTask:
		return newRunTaskHandler(cfgJSON, deps)
	case ReflexEmergencyAlert:
		return newEmergencyAlertHandler(cfgJSON, deps)
	default:
		return nil, fmt.Errorf("nib: unsupported action type %q", actionType)
	}
}

// ValidateDiagDepth advances one diagnostic depth level while blocking storms.
// maxDepth values <= 0 normalize to 1. A parentDepth >= maxDepth is rejected
// with ErrDiagDepthExceeded.
func ValidateDiagDepth(parentDepth, maxDepth int) (nextDepth int, err error) {
	if maxDepth <= 0 {
		maxDepth = defaultMaxDiagDepth
	}
	if parentDepth < 0 {
		return 0, fmt.Errorf("nib: parent diag depth %d must not be negative", parentDepth)
	}
	nextDepth = parentDepth + 1
	if parentDepth >= maxDepth {
		return nextDepth, fmt.Errorf("%w: parent depth %d >= max depth %d", ErrDiagDepthExceeded, parentDepth, maxDepth)
	}
	return nextDepth, nil
}

type flexInt int

func (f *flexInt) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = 0
		return nil
	}
	if trimmed[0] == '"' {
		var raw string
		if err := json.Unmarshal(trimmed, &raw); err != nil {
			return err
		}
		raw = strings.TrimSpace(raw)
		if raw == "" {
			*f = 0
			return nil
		}
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			parsed, ferr := strconv.ParseFloat(raw, 64)
			if ferr != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed != math.Trunc(parsed) {
				return fmt.Errorf("nib: invalid integer %q", raw)
			}
			value = int64(parsed)
		}
		*f = flexInt(value)
		return nil
	}
	var value int64
	if err := json.Unmarshal(trimmed, &value); err == nil {
		*f = flexInt(value)
		return nil
	}
	var parsed float64
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		return errors.New("nib: invalid integer")
	}
	if math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed != math.Trunc(parsed) {
		return errors.New("nib: integer value must be whole")
	}
	*f = flexInt(int64(parsed))
	return nil
}

func decodeConfigJSON(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return fmt.Errorf("nib: decode config: %w", err)
	}
	return nil
}

func decodeCursorObject(raw string, dst any) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if trimmed[0] != '{' {
		return errors.New("nib: cursor must be a JSON object")
	}
	if err := json.Unmarshal([]byte(trimmed), dst); err != nil {
		return fmt.Errorf("nib: decode cursor: %w", err)
	}
	return nil
}

func signalName(spec plugin.CollectorSpec) string {
	if name := strings.TrimSpace(spec.ID); name != "" {
		return name
	}
	return spec.SignalType
}

// --- nib_task_event poller -------------------------------------------------

type taskEventConfigWire struct {
	BaseURL      string  `json:"base_url"`
	TokenRef     string  `json:"token_ref"`
	Namespace    string  `json:"namespace"`
	MaxDiagDepth flexInt `json:"max_diag_depth"`
}

type taskEventCursor struct {
	AfterCursor uint64            `json:"after_cursor"`
	Seen        map[string]string `json:"seen,omitempty"`
	Order       []string          `json:"order,omitempty"`
}

func (c *taskEventCursor) normalize() {
	if c.Seen == nil {
		c.Seen = make(map[string]string)
	}
	seen := make(map[string]struct{}, len(c.Order))
	order := make([]string, 0, len(c.Seen))
	for _, key := range c.Order {
		if _, ok := c.Seen[key]; !ok {
			continue
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		order = append(order, key)
	}
	missing := make([]string, 0)
	for key := range c.Seen {
		if _, ok := seen[key]; !ok {
			missing = append(missing, key)
		}
	}
	sort.Strings(missing)
	order = append(order, missing...)
	for len(order) > defaultCursorCapacity {
		evicted := order[0]
		order = order[1:]
		delete(c.Seen, evicted)
	}
	c.Order = order
}

func (c *taskEventCursor) remember(key, signature string) bool {
	if c.Seen == nil {
		c.Seen = make(map[string]string)
	}
	if _, exists := c.Seen[key]; exists {
		return false
	}
	c.Seen[key] = signature
	c.Order = append(c.Order, key)
	for len(c.Order) > defaultCursorCapacity {
		evicted := c.Order[0]
		c.Order = c.Order[1:]
		delete(c.Seen, evicted)
	}
	return true
}

type taskEventPoller struct {
	spec         plugin.CollectorSpec
	client       *Client
	namespace    string
	maxDiagDepth int
	now          func() time.Time
}

func newTaskEventPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	var cfg taskEventConfigWire
	if err := decodeConfigJSON(spec.ConfigJSON, &cfg); err != nil {
		return nil, err
	}
	client, err := NewClient(ClientConfig{
		BaseURL:    cfg.BaseURL,
		TokenRef:   cfg.TokenRef,
		Secrets:    deps.Secrets,
		HTTPClient: deps.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	maxDiagDepth := int(cfg.MaxDiagDepth)
	if maxDiagDepth <= 0 {
		maxDiagDepth = defaultMaxDiagDepth
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	poller := &taskEventPoller{
		spec:         spec,
		client:       client,
		namespace:    strings.TrimSpace(cfg.Namespace),
		maxDiagDepth: maxDiagDepth,
		now:          now,
	}
	return poller.poll, nil
}

type taskEventPayload struct {
	TaskID          string `json:"task_id"`
	Status          string `json:"status"`
	WaitingHumanSec int64  `json:"waiting_human_sec"`
	DiagDepth       int    `json:"diag_depth"`
	DiagImmune      bool   `json:"diag_immune"`
}

type taskEventWirePayload struct {
	TaskID            string   `json:"task_id"`
	Status            string   `json:"status"`
	WaitingHumanSec   flexInt  `json:"waiting_human_sec"`
	WaitingSince      wireTime `json:"waiting_since"`
	WaitingHumanSince wireTime `json:"waiting_human_since"`
	NervDiagDepth     *flexInt `json:"nerv_diag_depth"`
	DiagDepth         *flexInt `json:"diag_depth"`
}

type taskEventInfo struct {
	taskID          string
	status          string
	waitingHumanSec int64
	diagDepth       int
}

func parseTaskEventInfo(ev TaskEvent, now time.Time) taskEventInfo {
	var payload taskEventWirePayload
	if len(ev.Payload) > 0 {
		_ = json.Unmarshal(ev.Payload, &payload)
	}
	info := taskEventInfo{
		taskID: strings.TrimSpace(ev.TaskID),
		status: strings.TrimSpace(ev.Status),
	}
	if info.taskID == "" {
		info.taskID = strings.TrimSpace(payload.TaskID)
	}
	if info.status == "" {
		info.status = strings.TrimSpace(payload.Status)
	}
	if info.status == "" {
		info.status = deriveTaskStatus(ev.Type)
	}
	switch {
	case ev.WaitingHumanSec != nil:
		info.waitingHumanSec = *ev.WaitingHumanSec
	case payload.WaitingHumanSec != 0:
		info.waitingHumanSec = int64(payload.WaitingHumanSec)
	case !payload.WaitingHumanSince.IsZero():
		info.waitingHumanSec = secondsSince(payload.WaitingHumanSince.Time, now)
	case !payload.WaitingSince.IsZero():
		info.waitingHumanSec = secondsSince(payload.WaitingSince.Time, now)
	}
	if info.waitingHumanSec < 0 {
		info.waitingHumanSec = 0
	}
	switch {
	case ev.NervDiagDepth != nil:
		info.diagDepth = *ev.NervDiagDepth
	case ev.DiagDepth != nil:
		info.diagDepth = *ev.DiagDepth
	case payload.NervDiagDepth != nil:
		info.diagDepth = int(*payload.NervDiagDepth)
	case payload.DiagDepth != nil:
		info.diagDepth = int(*payload.DiagDepth)
	}
	if info.diagDepth < 0 {
		info.diagDepth = 0
	}
	return info
}

func deriveTaskStatus(eventType string) string {
	lowered := strings.ToLower(strings.TrimSpace(eventType))
	switch {
	case lowered == "":
		return "unknown"
	case strings.Contains(lowered, "fail"), strings.Contains(lowered, "error"):
		return "failed"
	case strings.Contains(lowered, "succeed"), strings.Contains(lowered, "complete"), strings.Contains(lowered, "finish"):
		return "succeeded"
	case strings.Contains(lowered, "waiting_human"), strings.Contains(lowered, "waiting"):
		return "waiting_human"
	case strings.Contains(lowered, "cancel"):
		return "canceled"
	case strings.Contains(lowered, "start"), strings.Contains(lowered, "running"), strings.Contains(lowered, "progress"):
		return "running"
	case strings.Contains(lowered, "queue"), strings.Contains(lowered, "pending"), strings.Contains(lowered, "submit"):
		return "pending"
	default:
		return eventType
	}
}

func isTaskEventType(eventType string) bool {
	lowered := strings.ToLower(strings.TrimSpace(eventType))
	return strings.Contains(lowered, "task")
}

func (p *taskEventPoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	if err := ctx.Err(); err != nil {
		return plugin.PollResult{}, err
	}
	cur := taskEventCursor{Seen: make(map[string]string), Order: make([]string, 0)}
	if err := decodeCursorObject(rawCursor, &cur); err != nil {
		return plugin.PollResult{}, err
	}
	cur.normalize()
	page, decisionByTask, retryAfter, err := p.fetchTaskEvents(ctx, cur.AfterCursor)
	if err != nil {
		return plugin.PollResult{RetryAfter: retryAfter}, err
	}
	now := p.now().UTC()
	events := make([]plugin.EventEnvelope, 0, len(page.Events))
	for _, ev := range page.Events {
		envelope, ok, err := p.taskEventEnvelope(ev, &cur, decisionByTask, now)
		if err != nil {
			return plugin.PollResult{}, err
		}
		if ok {
			events = append(events, envelope)
		}
	}
	if page.NextCursor > cur.AfterCursor {
		cur.AfterCursor = page.NextCursor
	}
	if page.Gap && len(page.Events) == 0 && page.EarliestCursor > 0 && cur.AfterCursor < page.EarliestCursor-1 {
		cur.AfterCursor = page.EarliestCursor - 1
	}
	encoded, err := json.Marshal(cur)
	if err != nil {
		return plugin.PollResult{}, fmt.Errorf("nib: encode cursor: %w", err)
	}
	return plugin.PollResult{Events: events, NextCursor: string(encoded)}, nil
}

func (p *taskEventPoller) fetchTaskEvents(
	ctx context.Context,
	afterCursor uint64,
) (TaskEventPage, map[string]Decision, time.Duration, error) {
	page, err := p.client.ListTaskEvents(ctx, TaskEventFilter{
		AfterCursor: afterCursor,
		Limit:       defaultEventPageSize,
		Namespace:   p.namespace,
	})
	if err != nil {
		result, pollErr := retryablePollError(err)
		return TaskEventPage{}, nil, result.RetryAfter, pollErr
	}
	decisions, err := p.client.ListDecisions(ctx, DecisionFilter{OwnerNamespace: p.namespace})
	if err != nil && !isStatus(err, http.StatusNotFound) {
		result, pollErr := retryablePollError(err)
		return TaskEventPage{}, nil, result.RetryAfter, pollErr
	}
	return page, latestDecisionsByTask(decisions), 0, nil
}

func (p *taskEventPoller) taskEventEnvelope(
	ev TaskEvent,
	cur *taskEventCursor,
	decisionByTask map[string]Decision,
	now time.Time,
) (plugin.EventEnvelope, bool, error) {
	info := parseTaskEventInfo(ev, now)
	if info.taskID == "" && !isTaskEventType(ev.Type) {
		return plugin.EventEnvelope{}, false, nil
	}
	if ev.Cursor > 0 && ev.Cursor <= cur.AfterCursor {
		return plugin.EventEnvelope{}, false, nil
	}
	key := ev.EventID
	if key == "" {
		key = fmt.Sprintf("cursor:%d", ev.Cursor)
	}
	signature := info.status + "|" + strconv.Itoa(info.diagDepth)
	if !cur.remember(key, signature) {
		return plugin.EventEnvelope{}, false, nil
	}
	if ev.Cursor > cur.AfterCursor {
		cur.AfterCursor = ev.Cursor
	}
	waitingHumanSec := info.waitingHumanSec
	if decision, ok := decisionByTask[info.taskID]; ok {
		waitingHumanSec = decisionAwareWaitingSec(info, decision, waitingHumanSec, now)
	}
	payload, err := json.Marshal(taskEventPayload{
		TaskID:          info.taskID,
		Status:          info.status,
		WaitingHumanSec: waitingHumanSec,
		DiagDepth:       info.diagDepth,
		DiagImmune:      info.diagDepth >= p.maxDiagDepth,
	})
	if err != nil {
		return plugin.EventEnvelope{}, false, fmt.Errorf("nib: encode task event: %w", err)
	}
	eventID := ev.EventID
	if eventID == "" {
		eventID = fmt.Sprintf("nib:task:%s:%d", info.taskID, ev.Cursor)
	}
	resourceKey := "nib:task:" + info.taskID
	if info.taskID == "" {
		resourceKey = "nib:task:unknown"
	}
	envelope := plugin.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		SignalType:   p.spec.SignalType,
		SignalName:   signalName(p.spec),
		ResourceKey:  resourceKey,
		Payload:      payload,
	}
	if !ev.Timestamp.IsZero() {
		occurred := ev.Timestamp.UTC()
		envelope.OccurredAt = &occurred
	}
	return envelope, true, nil
}

func decisionAwareWaitingSec(info taskEventInfo, decision Decision, current int64, now time.Time) int64 {
	if current > 0 && !isWaitingHumanStatus(info.status) && !isPendingDecision(decision.Status) {
		return current
	}
	if secs, ok := decisionWaitingSec(decision, now); ok && secs > 0 {
		return secs
	}
	return current
}

func secondsSince(start, now time.Time) int64 {
	if start.IsZero() {
		return 0
	}
	secs := int64(now.Sub(start).Seconds())
	if secs < 0 {
		return 0
	}
	return secs
}

func latestDecisionsByTask(decisions []Decision) map[string]Decision {
	byTask := make(map[string]Decision, len(decisions))
	for _, decision := range decisions {
		taskID := strings.TrimSpace(decision.TaskID)
		if taskID == "" {
			continue
		}
		existing, ok := byTask[taskID]
		if !ok || decision.CreatedAt.After(existing.CreatedAt) {
			byTask[taskID] = decision
		}
	}
	return byTask
}

func decisionWaitingSec(decision Decision, now time.Time) (int64, bool) {
	if decision.CreatedAt.IsZero() {
		return 0, false
	}
	end := now
	if !decision.AnsweredAt.IsZero() {
		end = decision.AnsweredAt
	}
	secs := int64(end.Sub(decision.CreatedAt).Seconds())
	if secs < 0 {
		secs = 0
	}
	return secs, true
}

func isWaitingHumanStatus(status string) bool {
	lowered := strings.ToLower(strings.TrimSpace(status))
	return strings.Contains(lowered, "waiting") || strings.Contains(lowered, "human")
}

func isPendingDecision(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "", "pending", "open", "waiting", "waiting_human", "unanswered":
		return true
	default:
		return false
	}
}

// --- nib_worker_event poller -----------------------------------------------

type workerEventConfigWire struct {
	BaseURL  string `json:"base_url"`
	TokenRef string `json:"token_ref"`
}

type workerSignature struct {
	Status     string `json:"status"`
	QueueDepth int    `json:"queue_depth"`
}

type workerEventCursor struct {
	Workers map[string]workerSignature `json:"workers"`
	Order   []string                   `json:"order"`
	Seq     uint64                     `json:"seq,omitempty"`
}

func (c *workerEventCursor) normalize() {
	if c.Workers == nil {
		c.Workers = make(map[string]workerSignature)
	}
	seen := make(map[string]struct{}, len(c.Order))
	order := make([]string, 0, len(c.Workers))
	for _, id := range c.Order {
		if _, ok := c.Workers[id]; !ok {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		order = append(order, id)
	}
	missing := make([]string, 0)
	for id := range c.Workers {
		if _, ok := seen[id]; !ok {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	order = append(order, missing...)
	for len(order) > defaultCursorCapacity {
		evicted := order[0]
		order = order[1:]
		delete(c.Workers, evicted)
	}
	c.Order = order
}

func (c *workerEventCursor) addOrder(id string) {
	for _, existing := range c.Order {
		if existing == id {
			return
		}
	}
	c.Order = append(c.Order, id)
	for len(c.Order) > defaultCursorCapacity {
		evicted := c.Order[0]
		c.Order = c.Order[1:]
		delete(c.Workers, evicted)
	}
}

type workerEventPoller struct {
	spec   plugin.CollectorSpec
	client *Client
	now    func() time.Time
}

func newWorkerEventPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	var cfg workerEventConfigWire
	if err := decodeConfigJSON(spec.ConfigJSON, &cfg); err != nil {
		return nil, err
	}
	client, err := NewClient(ClientConfig{
		BaseURL:    cfg.BaseURL,
		TokenRef:   cfg.TokenRef,
		Secrets:    deps.Secrets,
		HTTPClient: deps.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	poller := &workerEventPoller{spec: spec, client: client, now: now}
	return poller.poll, nil
}

type workerEventPayload struct {
	WorkerID        string `json:"worker_id"`
	Status          string `json:"status"`
	QueueDepth      int    `json:"queue_depth"`
	LastHeartbeatAt string `json:"last_heartbeat_at"`
}

func (p *workerEventPoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	if err := ctx.Err(); err != nil {
		return plugin.PollResult{}, err
	}
	cur := workerEventCursor{Workers: make(map[string]workerSignature), Order: make([]string, 0)}
	if err := decodeCursorObject(rawCursor, &cur); err != nil {
		return plugin.PollResult{}, err
	}
	cur.normalize()
	page, err := p.client.ListWorkers(ctx, true)
	if err != nil {
		return retryablePollError(err)
	}
	now := p.now().UTC()
	events := make([]plugin.EventEnvelope, 0, len(page.Workers))
	present := make(map[string]struct{}, len(page.Workers))
	for _, worker := range page.Workers {
		id := strings.TrimSpace(worker.ProcessID)
		if id == "" {
			continue
		}
		present[id] = struct{}{}
		status := strings.TrimSpace(worker.Status)
		if status == "" {
			status = "unknown"
		}
		depth := worker.QueueDepth
		if depth <= 0 && worker.PendingClaims > 0 {
			depth = worker.PendingClaims
		}
		if depth <= 0 && page.PendingQueueDepth > 0 {
			depth = page.PendingQueueDepth
		}
		signature := workerSignature{Status: status, QueueDepth: depth}
		previous, known := cur.Workers[id]
		if !known {
			cur.addOrder(id)
		}
		cur.Workers[id] = signature
		if known && previous == signature {
			continue
		}
		event, err := p.newWorkerEvent(&cur, id, status, depth, worker.LastHeartbeatAt, now)
		if err != nil {
			return plugin.PollResult{}, err
		}
		events = append(events, event)
	}
	for _, id := range append([]string(nil), cur.Order...) {
		if _, ok := present[id]; ok {
			continue
		}
		previous, known := cur.Workers[id]
		if known && previous.Status == "offline" {
			continue
		}
		cur.Workers[id] = workerSignature{Status: "offline", QueueDepth: 0}
		event, err := p.newWorkerEvent(&cur, id, "offline", 0, time.Time{}, now)
		if err != nil {
			return plugin.PollResult{}, err
		}
		events = append(events, event)
	}
	encoded, err := json.Marshal(cur)
	if err != nil {
		return plugin.PollResult{}, fmt.Errorf("nib: encode cursor: %w", err)
	}
	return plugin.PollResult{Events: events, NextCursor: string(encoded)}, nil
}

func (p *workerEventPoller) newWorkerEvent(
	cur *workerEventCursor,
	workerID, status string,
	queueDepth int,
	heartbeat, now time.Time,
) (plugin.EventEnvelope, error) {
	cur.Seq++
	eventID := fmt.Sprintf("nib:worker:%s:%d", workerID, cur.Seq)
	heartbeatText := ""
	if !heartbeat.IsZero() {
		heartbeatText = heartbeat.UTC().Format(time.RFC3339Nano)
	}
	payload, err := json.Marshal(workerEventPayload{
		WorkerID:        workerID,
		Status:          status,
		QueueDepth:      queueDepth,
		LastHeartbeatAt: heartbeatText,
	})
	if err != nil {
		return plugin.EventEnvelope{}, fmt.Errorf("nib: encode worker event: %w", err)
	}
	envelope := plugin.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		SignalType:   p.spec.SignalType,
		SignalName:   signalName(p.spec),
		ResourceKey:  "nib:worker:" + workerID,
		Payload:      payload,
	}
	if !heartbeat.IsZero() {
		occurred := heartbeat.UTC()
		envelope.OccurredAt = &occurred
	}
	return envelope, nil
}

// --- nib_run_task handler --------------------------------------------------

// RunTaskConfig is the validated nib_run_task escape-hatch configuration.
type RunTaskConfig struct {
	Executor        string            `json:"executor"`
	Priority        int               `json:"priority"`
	Resources       map[string]string `json:"resources,omitempty"`
	Inputs          map[string]string `json:"inputs,omitempty"`
	SecretRefs      []string          `json:"secret_refs,omitempty"`
	Payload         string            `json:"payload,omitempty"`
	RecoveryPolicy  string            `json:"recovery_policy"`
	ParentDiagDepth int               `json:"parent_diag_depth"`
	MaxDiagDepth    int               `json:"max_diag_depth"`
}

// ParseRunTaskConfig decodes and validates nib_run_task attributes. The
// recovery_policy defaults to "manual" and only manual/automatic are allowed.
func ParseRunTaskConfig(cfgJSON []byte) (RunTaskConfig, error) {
	var wire struct {
		Executor        string          `json:"executor"`
		Priority        flexInt         `json:"priority"`
		Resources       json.RawMessage `json:"resources"`
		Inputs          json.RawMessage `json:"inputs"`
		SecretRefs      json.RawMessage `json:"secret_refs"`
		Payload         string          `json:"payload"`
		RecoveryPolicy  string          `json:"recovery_policy"`
		ParentDiagDepth flexInt         `json:"parent_diag_depth"`
		MaxDiagDepth    flexInt         `json:"max_diag_depth"`
	}
	if err := decodeConfigJSON(cfgJSON, &wire); err != nil {
		return RunTaskConfig{}, err
	}
	executor := strings.TrimSpace(wire.Executor)
	if executor == "" {
		return RunTaskConfig{}, errors.New("nib: nib_run_task executor is required")
	}
	resources, err := decodeStringMap(wire.Resources)
	if err != nil {
		return RunTaskConfig{}, fmt.Errorf("nib: nib_run_task resources: %w", err)
	}
	inputs, err := decodeStringMap(wire.Inputs)
	if err != nil {
		return RunTaskConfig{}, fmt.Errorf("nib: nib_run_task inputs: %w", err)
	}
	secretRefs, err := decodeStringList(wire.SecretRefs)
	if err != nil {
		return RunTaskConfig{}, fmt.Errorf("nib: nib_run_task secret_refs: %w", err)
	}
	for _, ref := range secretRefs {
		if _, err := plugin.ParseSecretRef(ref); err != nil {
			return RunTaskConfig{}, fmt.Errorf("nib: nib_run_task invalid secret_ref %q: %w", ref, err)
		}
	}
	policy := strings.TrimSpace(wire.RecoveryPolicy)
	if policy == "" {
		policy = recoveryPolicyManual
	}
	if policy != recoveryPolicyManual && policy != recoveryPolicyAutomatic {
		return RunTaskConfig{}, fmt.Errorf("%w: %q (allowed: manual, automatic)", ErrInvalidRecoveryPolicy, policy)
	}
	parentDepth := int(wire.ParentDiagDepth)
	maxDepth := int(wire.MaxDiagDepth)
	if maxDepth <= 0 {
		maxDepth = defaultMaxDiagDepth
	}
	if _, err := ValidateDiagDepth(parentDepth, maxDepth); err != nil {
		return RunTaskConfig{}, err
	}
	return RunTaskConfig{
		Executor:        executor,
		Priority:        int(wire.Priority),
		Resources:       resources,
		Inputs:          inputs,
		SecretRefs:      secretRefs,
		Payload:         wire.Payload,
		RecoveryPolicy:  policy,
		ParentDiagDepth: parentDepth,
		MaxDiagDepth:    maxDepth,
	}, nil
}

func decodeStringMap(raw json.RawMessage) (map[string]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var inner string
		if err := json.Unmarshal(trimmed, &inner); err != nil {
			return nil, errors.New("invalid map attribute")
		}
		inner = strings.TrimSpace(inner)
		if inner == "" {
			return nil, nil
		}
		trimmed = []byte(inner)
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("attribute must be a JSON object")
	}
	var values map[string]any
	if err := json.Unmarshal(trimmed, &values); err == nil {
		return stringifyMap(values)
	}
	return parseHCLStringMap(string(trimmed))
}

func stringifyMap(values map[string]any) (map[string]string, error) {
	out := make(map[string]string, len(values))
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := values[key]
		switch typed := value.(type) {
		case nil:
			out[key] = ""
		case string:
			out[key] = typed
		case float64:
			out[key] = strconv.FormatFloat(typed, 'f', -1, 64)
		case bool:
			out[key] = strconv.FormatBool(typed)
		default:
			return nil, fmt.Errorf("map attribute %q must be a scalar", key)
		}
	}
	return out, nil
}

func decodeStringList(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var inner string
		if err := json.Unmarshal(trimmed, &inner); err != nil {
			return nil, errors.New("invalid list attribute")
		}
		inner = strings.TrimSpace(inner)
		if inner == "" {
			return nil, nil
		}
		trimmed = []byte(inner)
	}
	if len(trimmed) == 0 {
		return nil, nil
	}
	if trimmed[0] != '[' {
		return nil, errors.New("attribute must be a JSON array")
	}
	var items []any
	if err := json.Unmarshal(trimmed, &items); err == nil {
		out := make([]string, 0, len(items))
		for _, item := range items {
			value, ok := item.(string)
			if !ok {
				return nil, errors.New("list attribute entries must be strings")
			}
			out = append(out, value)
		}
		return out, nil
	}
	return parseHCLStringList(string(trimmed))
}

func parseHCLStringMap(input string) (map[string]string, error) {
	trimmed := strings.TrimSpace(input)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, errors.New("attribute must be a JSON object")
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		return map[string]string{}, nil
	}
	entries, err := splitTopLevelAttribute(inner)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(entries))
	for _, entry := range entries {
		key, value, ok := cutMapEntry(entry)
		if !ok {
			return nil, errors.New("invalid map attribute entry")
		}
		key = unquoteAttributeScalar(strings.TrimSpace(key))
		if key == "" {
			return nil, errors.New("map attribute key must not be blank")
		}
		out[key] = unquoteAttributeScalar(strings.TrimSpace(value))
	}
	return out, nil
}

func parseHCLStringList(input string) ([]string, error) {
	trimmed := strings.TrimSpace(input)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return nil, errors.New("attribute must be a JSON array")
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		return []string{}, nil
	}
	parts, err := splitTopLevelAttribute(inner)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, unquoteAttributeScalar(strings.TrimSpace(part)))
	}
	return out, nil
}

func splitTopLevelAttribute(input string) ([]string, error) {
	parts := make([]string, 0)
	var current strings.Builder
	depth := 0
	inQuote := false
	escaped := false
	flush := func() {
		if part := strings.TrimSpace(current.String()); part != "" {
			parts = append(parts, part)
		}
		current.Reset()
	}
	for i := 0; i < len(input); i++ {
		ch := input[i]
		if inQuote {
			current.WriteByte(ch)
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuote = false
			}
			continue
		}
		switch ch {
		case '"':
			inQuote = true
			current.WriteByte(ch)
		case '{', '[', '(':
			depth++
			current.WriteByte(ch)
		case '}', ']', ')':
			depth--
			if depth < 0 {
				return nil, errors.New("unbalanced attribute syntax")
			}
			current.WriteByte(ch)
		case ',', '\n':
			if depth == 0 {
				flush()
			} else {
				current.WriteByte(ch)
			}
		default:
			current.WriteByte(ch)
		}
	}
	if inQuote || depth != 0 {
		return nil, errors.New("unbalanced attribute syntax")
	}
	flush()
	return parts, nil
}

func cutMapEntry(entry string) (string, string, bool) {
	inQuote := false
	escaped := false
	for i := 0; i < len(entry); i++ {
		ch := entry[i]
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuote = false
			}
			continue
		}
		if ch == '"' {
			inQuote = true
			continue
		}
		if ch == '=' || ch == ':' {
			return entry[:i], entry[i+1:], true
		}
	}
	return "", "", false
}

func unquoteAttributeScalar(value string) string {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		if unquoted, err := strconv.Unquote(trimmed); err == nil {
			return unquoted
		}
	}
	return trimmed
}

type runTaskHandler struct {
	cfg RunTaskConfig
	now func() time.Time
}

var _ plugin.ActionHandler = (*runTaskHandler)(nil)

func newRunTaskHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	cfg, err := ParseRunTaskConfig(cfgJSON)
	if err != nil {
		return nil, err
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &runTaskHandler{cfg: cfg, now: now}, nil
}

// Config returns the validated run-task configuration.
func (h *runTaskHandler) Config() RunTaskConfig { return h.cfg }

// RecoveryPolicy returns the effective recovery policy ("manual" by default).
func (h *runTaskHandler) RecoveryPolicy() string { return h.cfg.RecoveryPolicy }

// Execute is an unconditional local fail-closed stub: nib_run_task must be
// offloaded through adapters/nib and never executed locally.
func (h *runTaskHandler) Execute(ctx context.Context, req plugin.ActionRequest) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	return spi.ActionReceipt{
		OperationID:  req.Causal.OperationID,
		Status:       spi.ActionStatusFailed,
		ErrorMessage: spi.ErrNibRequired.Error(),
		ObservedAt:   h.now().UTC(),
	}, fmt.Errorf("nib: nib_run_task requires the nib adapter: %w", spi.ErrNibRequired)
}

// Reconcile never replays a non-replayable task and returns unknown status.
func (h *runTaskHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	return spi.ActionReceipt{
		OperationID: operationID,
		Status:      spi.ActionStatusUnknown,
		RemoteRef:   remoteRef,
		ObservedAt:  h.now().UTC(),
	}, nil
}
