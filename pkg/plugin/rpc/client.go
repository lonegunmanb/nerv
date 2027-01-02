package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc/proto"
	"github.com/zclconf/go-cty/cty"
	"google.golang.org/grpc"
)

const metadataTimeout = 10 * time.Second

type metadataSnapshot struct {
	name             string
	protocolVersion  int32
	schemas          []plugin.BlockSchema
	supportsJudge    bool
	supportsTask     bool
	configSecretKeys []string
}

// Client transparently implements plugin.Provider, plugin.JudgeProvider, and
// plugin.TaskProvider over the ProviderService gRPC contract.
type Client struct {
	conn     *grpc.ClientConn
	service  proto.ProviderServiceClient
	callOpts []grpc.CallOption
	metadata *metadataSnapshot
	loadErr  error
}

var (
	_ plugin.Provider       = (*Client)(nil)
	_ plugin.JudgeProvider  = (*Client)(nil)
	_ plugin.TaskProvider   = (*Client)(nil)
	_ plugin.ActionHandler  = (*actionHandler)(nil)
	_ plugin.JudgeEvaluator = (*judgeEvaluator)(nil)
	_ plugin.TaskExecutor   = (*taskExecutor)(nil)
)

// NewClient dials an existing gRPC connection and caches provider metadata.
func NewClient(conn *grpc.ClientConn) *Client {
	c := &Client{conn: conn, callOpts: CallOptions()}
	if conn == nil {
		c.loadErr = errors.New("rpc: grpc client connection is nil")
		return c
	}
	c.service = proto.NewProviderServiceClient(conn)
	c.loadMetadata()
	return c
}

func (c *Client) loadMetadata() {
	ctx, cancel := context.WithTimeout(context.Background(), metadataTimeout)
	defer cancel()
	resp, err := c.service.GetMetadata(ctx, &proto.GetMetadataRequest{}, c.callOpts...)
	if err != nil {
		c.loadErr = fromStatusError(err)
		return
	}
	if resp == nil {
		c.loadErr = errors.New("rpc: provider metadata response is nil")
		return
	}
	if resp.GetProtocolVersion() != int32(ProtocolVersion) {
		c.loadErr = fmt.Errorf("rpc: unsupported provider protocol version %d (want %d)", resp.GetProtocolVersion(), ProtocolVersion)
		return
	}
	schemas, err := decodeBlockSchemas(resp.GetSchemas())
	if err != nil {
		c.loadErr = err
		return
	}
	c.metadata = &metadataSnapshot{
		name:             resp.GetName(),
		protocolVersion:  resp.GetProtocolVersion(),
		schemas:          schemas,
		supportsJudge:    resp.GetSupportsJudge(),
		supportsTask:     resp.GetSupportsTask(),
		configSecretKeys: slices.Clone(resp.GetConfigSecretKeys()),
	}
}

func (c *Client) snapshot() (*metadataSnapshot, error) {
	if c.metadata != nil {
		return c.metadata, nil
	}
	if c.loadErr != nil {
		return nil, c.loadErr
	}
	return nil, errors.New("rpc: provider metadata unavailable")
}

// Name returns the provider name advertised by GetMetadata.
func (c *Client) Name() string {
	if c.metadata == nil {
		return ""
	}
	return c.metadata.name
}

// Schemas returns the decoded block schemas advertised by GetMetadata.
func (c *Client) Schemas() []plugin.BlockSchema {
	if c.metadata == nil {
		return nil
	}
	return cloneBlockSchemas(c.metadata.schemas)
}

// HealthCheck probes the plugin process health endpoint.
func (c *Client) HealthCheck(ctx context.Context) (bool, string, error) {
	if c.service == nil {
		return false, "", errors.New("rpc: grpc client connection is nil")
	}
	resp, err := c.service.HealthCheck(ctx, &proto.HealthCheckRequest{}, c.callOpts...)
	if err != nil {
		return false, "", fromStatusError(err)
	}
	return resp.GetOk(), resp.GetMessage(), nil
}

// NewPoller returns a PollFunc bound to spec after validating the signal type
// against the cached schema table.
func (c *Client) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	snap, err := c.snapshot()
	if err != nil {
		return nil, err
	}
	schema, ok := findSchema(snap.schemas, plugin.KindSignal, spec.SignalType)
	if !ok {
		return nil, fmt.Errorf("rpc: provider %q: unsupported signal type %q", snap.name, spec.SignalType)
	}
	schemas := []plugin.BlockSchema{schema}
	return func(ctx context.Context, cursor string) (plugin.PollResult, error) {
		refs := collectSecretRefs(snap, schemas, spec.ConfigJSON, nil)
		secrets, err := resolveSecretRefs(ctx, deps.Secrets, refs)
		if err != nil {
			return plugin.PollResult{}, err
		}
		resp, err := c.service.Poll(ctx, &proto.PollRequest{
			Spec:            encodeCollectorSpec(spec),
			Cursor:          cursor,
			ResolvedSecrets: secrets,
		}, c.callOpts...)
		if err != nil {
			return plugin.PollResult{}, fromStatusErrorWithSecrets(err, secrets)
		}
		events := filterSelfEchoEvents(decodeEventEnvelopes(resp.GetEvents()), deps.Echo)
		return plugin.PollResult{
			Events:     events,
			NextCursor: resp.GetNextCursor(),
			RetryAfter: time.Duration(resp.GetRetryAfterNs()),
		}, nil
	}, nil
}

// NewActionHandler returns an ActionHandler bound to actionType and cfgJSON.
func (c *Client) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	snap, err := c.snapshot()
	if err != nil {
		return nil, err
	}
	schema, ok := findSchema(snap.schemas, plugin.KindReflex, actionType)
	if !ok {
		return nil, fmt.Errorf("rpc: provider %q: unsupported action type %q", snap.name, actionType)
	}
	return &actionHandler{
		client:     c,
		snap:       snap,
		schemas:    []plugin.BlockSchema{schema},
		actionType: actionType,
		cfgJSON:    cloneBytes(cfgJSON),
		deps:       deps,
	}, nil
}

// NewJudgeEvaluator prepares the plugin judge and returns its endpoint trust,
// host, and evaluator.
func (c *Client) NewJudgeEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	snap, err := c.snapshot()
	if err != nil {
		return nil, "", "", err
	}
	if !snap.supportsJudge {
		return nil, "", "", unimplementedError("rpc: judge capability not implemented")
	}
	schemas := schemasOfKind(snap.schemas, plugin.KindJudge)
	refs := collectSecretRefs(snap, schemas, cfgJSON, nil)
	ctx, cancel := context.WithTimeout(context.Background(), metadataTimeout)
	defer cancel()
	secrets, err := resolveSecretRefs(ctx, deps.Secrets, refs)
	if err != nil {
		return nil, "", "", err
	}
	resp, err := c.service.PrepareJudge(ctx, &proto.PrepareJudgeRequest{
		CfgJson:         cloneBytes(cfgJSON),
		ResolvedSecrets: secrets,
	}, c.callOpts...)
	if err != nil {
		return nil, "", "", fromStatusErrorWithSecrets(err, secrets)
	}
	return &judgeEvaluator{
		client:  c,
		snap:    snap,
		schemas: schemas,
		cfgJSON: cloneBytes(cfgJSON),
		deps:    deps,
		kind:    resp.GetJudgeKind(),
	}, plugin.EndpointTrust(resp.GetEndpointTrust()), resp.GetEndpointHost(), nil
}

// NewTaskExecutor returns a TaskExecutor bound to taskType and cfgJSON.
func (c *Client) NewTaskExecutor(taskType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.TaskExecutor, error) {
	snap, err := c.snapshot()
	if err != nil {
		return nil, err
	}
	if !snap.supportsTask {
		return nil, unimplementedError("rpc: task capability not implemented")
	}
	schema, ok := findSchema(snap.schemas, plugin.KindTask, taskType)
	if !ok {
		return nil, fmt.Errorf("rpc: provider %q: unsupported task type %q", snap.name, taskType)
	}
	return &taskExecutor{
		client:   c,
		snap:     snap,
		schema:   schema,
		taskType: taskType,
		cfgJSON:  cloneBytes(cfgJSON),
		deps:     deps,
	}, nil
}

type actionHandler struct {
	client     *Client
	snap       *metadataSnapshot
	schemas    []plugin.BlockSchema
	actionType string
	cfgJSON    []byte
	deps       plugin.ProviderDeps
}

func (h *actionHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	refs := collectSecretRefs(h.snap, h.schemas, h.cfgJSON, req.PayloadJSON)
	secrets, err := resolveSecretRefs(ctx, h.deps.Secrets, refs)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	resp, err := h.client.service.ExecuteAction(ctx, &proto.ExecuteActionRequest{
		ActionType:      h.actionType,
		CfgJson:         cloneBytes(h.cfgJSON),
		Request:         encodeActionRequest(req),
		ResolvedSecrets: secrets,
	}, h.client.callOpts...)
	if err != nil {
		return plugin.ActionReceipt{}, fromStatusErrorWithSecrets(err, secrets)
	}
	if h.deps.Echo != nil {
		_ = h.deps.Echo.RecordOperation(req.Causal.OperationID)
	}
	return decodeActionReceipt(resp.GetReceipt()), nil
}

func (h *actionHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	refs := collectSecretRefs(h.snap, h.schemas, h.cfgJSON, nil)
	secrets, err := resolveSecretRefs(ctx, h.deps.Secrets, refs)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	resp, err := h.client.service.ReconcileAction(ctx, &proto.ReconcileActionRequest{
		ActionType:      h.actionType,
		CfgJson:         cloneBytes(h.cfgJSON),
		OperationId:     operationID,
		RemoteRef:       remoteRef,
		ResolvedSecrets: secrets,
	}, h.client.callOpts...)
	if err != nil {
		return plugin.ActionReceipt{}, fromStatusErrorWithSecrets(err, secrets)
	}
	return decodeActionReceipt(resp.GetReceipt()), nil
}

type judgeEvaluator struct {
	client  *Client
	snap    *metadataSnapshot
	schemas []plugin.BlockSchema
	cfgJSON []byte
	deps    plugin.ProviderDeps
	kind    string
}

func (e *judgeEvaluator) Kind() string { return e.kind }

func (e *judgeEvaluator) Evaluate(ctx context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	refs := collectSecretRefs(e.snap, e.schemas, e.cfgJSON, nil)
	secrets, err := resolveSecretRefs(ctx, e.deps.Secrets, refs)
	if err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	resp, err := e.client.service.EvaluateJudge(ctx, &proto.EvaluateJudgeRequest{
		CfgJson:         cloneBytes(e.cfgJSON),
		Request:         encodeJudgeRequest(req),
		ResolvedSecrets: secrets,
	}, e.client.callOpts...)
	if err != nil {
		return plugin.JudgeResultEnvelope{}, fromStatusErrorWithSecrets(err, secrets)
	}
	return decodeJudgeResultEnvelope(resp.GetEnvelope()), nil
}

type taskExecutor struct {
	client   *Client
	snap     *metadataSnapshot
	schema   plugin.BlockSchema
	taskType string
	cfgJSON  []byte
	deps     plugin.ProviderDeps
}

func (e *taskExecutor) Run(ctx context.Context, req plugin.TaskInvocation) (plugin.TaskOutcome, error) {
	refs := collectSecretRefs(e.snap, []plugin.BlockSchema{e.schema}, e.cfgJSON, req.PayloadJSON)
	secrets, err := resolveSecretRefs(ctx, e.deps.Secrets, refs)
	if err != nil {
		return plugin.TaskOutcome{}, err
	}
	resp, err := e.client.service.RunTask(ctx, &proto.RunTaskRequest{
		TaskType:        e.taskType,
		CfgJson:         cloneBytes(e.cfgJSON),
		Request:         encodeTaskInvocation(req),
		ResolvedSecrets: secrets,
	}, e.client.callOpts...)
	if err != nil {
		return plugin.TaskOutcome{}, fromStatusErrorWithSecrets(err, secrets)
	}
	return decodeTaskOutcome(resp.GetOutcome()), nil
}

func findSchema(schemas []plugin.BlockSchema, kind plugin.BlockKind, typeName string) (plugin.BlockSchema, bool) {
	for _, schema := range schemas {
		if schema.Kind == kind && schema.TypeName == typeName {
			return schema, true
		}
	}
	return plugin.BlockSchema{}, false
}

func cloneBlockSchemas(schemas []plugin.BlockSchema) []plugin.BlockSchema {
	if schemas == nil {
		return nil
	}
	out := make([]plugin.BlockSchema, len(schemas))
	for i, schema := range schemas {
		out[i] = cloneBlockSchema(schema)
	}
	return out
}

func cloneBlockSchema(schema plugin.BlockSchema) plugin.BlockSchema {
	out := schema
	if schema.Attributes != nil {
		out.Attributes = make(map[string]plugin.AttrSchema, len(schema.Attributes))
		for name, attr := range schema.Attributes {
			out.Attributes[name] = attr
		}
	}
	if schema.Outputs != nil {
		out.Outputs = make(map[string]cty.Type, len(schema.Outputs))
		for name, typ := range schema.Outputs {
			out.Outputs[name] = typ
		}
	}
	if schema.OutputAnswers != nil {
		out.OutputAnswers = make(map[string]plugin.AnswerKind, len(schema.OutputAnswers))
		for name, kind := range schema.OutputAnswers {
			out.OutputAnswers[name] = kind
		}
	}
	return out
}

func schemasOfKind(schemas []plugin.BlockSchema, kind plugin.BlockKind) []plugin.BlockSchema {
	var out []plugin.BlockSchema
	for _, schema := range schemas {
		if schema.Kind == kind {
			out = append(out, schema)
		}
	}
	return out
}

type refSet struct {
	seen map[string]struct{}
}

func newRefSet() *refSet { return &refSet{seen: make(map[string]struct{})} }

func (r *refSet) add(ref string) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return
	}
	r.seen[ref] = struct{}{}
}

func (r *refSet) addAll(refs []string) {
	for _, ref := range refs {
		r.add(ref)
	}
}

func (r *refSet) sorted() []string {
	if len(r.seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(r.seen))
	for ref := range r.seen {
		out = append(out, ref)
	}
	slices.Sort(out)
	return out
}

func collectSecretRefs(snap *metadataSnapshot, schemas []plugin.BlockSchema, cfgJSON, payloadJSON []byte) []string {
	refs := newRefSet()
	refs.addAll(collectConfigSecretRefs(snap, schemas, cfgJSON))
	refs.addAll(collectPayloadSecretRefs(schemas, payloadJSON))
	return refs.sorted()
}

func collectConfigSecretRefs(snap *metadataSnapshot, schemas []plugin.BlockSchema, cfgJSON []byte) []string {
	obj := decodeJSONObject(cfgJSON)
	if len(obj) == 0 {
		return nil
	}
	refs := newRefSet()
	for key, raw := range obj {
		if isProviderSecretKey(key, snap.configSecretKeys) {
			if value, ok := jsonStringValue(raw); ok {
				refs.add(value)
			}
		}
	}
	for _, schema := range schemas {
		for name, attr := range schema.Attributes {
			if !attr.SecretRef {
				continue
			}
			key := attr.Name
			if key == "" {
				key = name
			}
			if raw, ok := obj[key]; ok {
				if value, ok := jsonStringValue(raw); ok {
					refs.add(value)
				}
			}
		}
	}
	return refs.sorted()
}

func collectPayloadSecretRefs(schemas []plugin.BlockSchema, payloadJSON []byte) []string {
	obj := decodeJSONObject(payloadJSON)
	if len(obj) == 0 {
		return nil
	}
	refs := newRefSet()
	for _, schema := range schemas {
		for name, attr := range schema.Attributes {
			if !attr.SecretRef {
				continue
			}
			key := attr.Name
			if key == "" {
				key = name
			}
			if raw, ok := obj[key]; ok {
				if value, ok := jsonStringValue(raw); ok {
					refs.add(value)
				}
			}
		}
	}
	return refs.sorted()
}

func isProviderSecretKey(key string, declared []string) bool {
	if key == "token_ref" || key == "api_key_ref" || strings.HasSuffix(key, "_secret_ref") {
		return true
	}
	return slices.Contains(declared, key)
}

func decodeJSONObject(raw []byte) map[string]json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	return obj
}

func jsonStringValue(raw json.RawMessage) (string, bool) {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", false
	}
	if strings.TrimSpace(value) == "" {
		return "", false
	}
	return value, true
}

func resolveSecretRefs(ctx context.Context, resolver plugin.SecretResolver, refs []string) (map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, nil
	}
	if resolver == nil {
		return nil, fmt.Errorf("rpc: secret resolver is nil: %w", plugin.ErrSecretNotFound)
	}
	out := make(map[string]string, len(refs))
	for _, ref := range refs {
		value, err := resolver.Resolve(ctx, ref)
		if err != nil {
			return nil, fmt.Errorf("rpc: resolve secret ref %q: %w", ref, err)
		}
		out[ref] = value.Value()
	}
	return out, nil
}

func filterSelfEchoEvents(events []plugin.EventEnvelope, echo *plugin.EchoGuard) []plugin.EventEnvelope {
	if echo == nil || len(events) == 0 {
		return events
	}
	filtered := make([]plugin.EventEnvelope, 0, len(events))
	for _, event := range events {
		if isSelfEchoEvent(event, echo) {
			continue
		}
		filtered = append(filtered, event)
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func isSelfEchoEvent(event plugin.EventEnvelope, echo *plugin.EchoGuard) bool {
	senders, bodies := eventEchoFields(event.Payload)
	for _, sender := range senders {
		for _, body := range bodies {
			if echo.IsSelfEcho(sender, body) {
				return true
			}
		}
	}
	return false
}

func eventEchoFields(payload []byte) (senders, bodies []string) {
	if len(payload) == 0 {
		return nil, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return nil, nil
	}
	for _, key := range []string{"author", "sender", "login", "sender_id", "author_id"} {
		senders = appendSenderValue(senders, obj[key])
	}
	if nested, ok := obj["user"].(map[string]any); ok {
		for _, key := range []string{"login", "id", "name"} {
			senders = appendSenderValue(senders, nested[key])
		}
	} else {
		senders = appendSenderValue(senders, obj["user"])
	}
	for _, key := range []string{"body", "text", "content", "message"} {
		if value, ok := obj[key].(string); ok && strings.TrimSpace(value) != "" {
			bodies = append(bodies, value)
		}
	}
	return senders, bodies
}

func appendSenderValue(senders []string, value any) []string {
	switch typed := value.(type) {
	case string:
		if strings.TrimSpace(typed) != "" {
			return append(senders, typed)
		}
	case float64:
		return append(senders, strconv.FormatInt(int64(typed), 10))
	}
	return senders
}
