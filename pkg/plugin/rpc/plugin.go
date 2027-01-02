// Package rpc bridges nerv provider plugins over hashicorp/go-plugin gRPC.
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	goplugin "github.com/hashicorp/go-plugin"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc/proto"
	"github.com/zclconf/go-cty/cty"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// ProtocolVersion is the frozen wire protocol version for nerv providers.
	ProtocolVersion = 1
	// MagicCookieKey and MagicCookieValue gate go-plugin subprocess startup.
	MagicCookieKey   = "NERV_PLUGIN_MAGIC_COOKIE"
	MagicCookieValue = "nerv-provider-grpc-v1"
	// MaxMessageBytes bounds every request and response to 4 MiB.
	MaxMessageBytes = 4 << 20

	pluginName = "provider"

	sentinelNibRequired     = "nib_required"
	sentinelSecretNotFound  = "secret_not_found"
	sentinelContextCanceled = "context_canceled"
	sentinelContextDeadline = "context_deadline_exceeded"
)

// ErrUnimplemented marks optional provider capabilities that are not exposed.
var ErrUnimplemented = errors.New("rpc: plugin capability unimplemented")

// HandshakeConfig is shared by plugin servers and hosts.
var HandshakeConfig = goplugin.HandshakeConfig{
	ProtocolVersion:  ProtocolVersion,
	MagicCookieKey:   MagicCookieKey,
	MagicCookieValue: MagicCookieValue,
}

// PluginMap is the canonical go-plugin map for dispending the provider plugin.
var PluginMap = map[string]goplugin.Plugin{
	pluginName: &GRPCPlugin{},
}

// GRPCPlugin adapts a plugin.Provider to hashicorp/go-plugin's gRPC protocol.
type GRPCPlugin struct {
	goplugin.NetRPCUnsupportedPlugin
	Impl plugin.Provider
}

// GRPCServer registers the provider service on the go-plugin gRPC server.
func (p *GRPCPlugin) GRPCServer(_ *goplugin.GRPCBroker, s *grpc.Server) error {
	if p == nil || p.Impl == nil {
		return errors.New("rpc: plugin provider implementation is nil")
	}
	if s == nil {
		return errors.New("rpc: grpc server is nil")
	}
	proto.RegisterProviderServiceServer(s, NewServer(p.Impl))
	return nil
}

// GRPCClient returns the transparent gRPC client adapter.
func (p *GRPCPlugin) GRPCClient(_ context.Context, _ *goplugin.GRPCBroker, conn *grpc.ClientConn) (any, error) {
	if conn == nil {
		return nil, errors.New("rpc: grpc client connection is nil")
	}
	client := NewClient(conn)
	if _, err := client.snapshot(); err != nil {
		return nil, err
	}
	return client, nil
}

// Serve starts the go-plugin gRPC server for p. External plugin binaries call
// this from main() as a one-liner.
func Serve(p plugin.Provider) {
	if p == nil {
		panic("rpc: Serve requires a non-nil provider")
	}
	goplugin.Serve(&goplugin.ServeConfig{
		HandshakeConfig: HandshakeConfig,
		Plugins: map[string]goplugin.Plugin{
			pluginName: &GRPCPlugin{Impl: p},
		},
		GRPCServer: func(opts []grpc.ServerOption) *grpc.Server {
			opts = append(opts, ServerOptions()...)
			return goplugin.DefaultGRPCServer(opts)
		},
	})
}

// ServerOptions enforces the 4 MiB message ceiling on a gRPC server.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.MaxSendMsgSize(MaxMessageBytes),
	}
}

// CallOptions enforces the 4 MiB message ceiling on every client RPC.
func CallOptions() []grpc.CallOption {
	return []grpc.CallOption{
		grpc.MaxCallRecvMsgSize(MaxMessageBytes),
		grpc.MaxCallSendMsgSize(MaxMessageBytes),
	}
}

// IsUnimplemented reports whether err signals an unsupported optional capability.
func IsUnimplemented(err error) bool {
	return errors.Is(err, ErrUnimplemented) || status.Code(err) == codes.Unimplemented
}

type mappedError struct {
	sentinel error
	code     codes.Code
	message  string
}

func (e *mappedError) Error() string {
	if e.message == "" {
		return e.sentinel.Error()
	}
	return fmt.Sprintf("%s: %s", e.sentinel.Error(), e.message)
}

func (e *mappedError) Unwrap() error { return e.sentinel }

func (e *mappedError) GRPCStatus() *status.Status { return status.New(e.code, e.message) }

func unimplementedError(message string) error {
	return &mappedError{sentinel: ErrUnimplemented, code: codes.Unimplemented, message: message}
}

func toStatusError(err error, resolved map[string]string) error {
	if err == nil {
		return nil
	}
	message := redactSecrets(err.Error(), resolved)
	switch {
	case errors.Is(err, spi.ErrNibRequired):
		return withErrorDetail(codes.FailedPrecondition, sentinelNibRequired, message)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return withErrorDetail(codes.NotFound, sentinelSecretNotFound, message)
	case errors.Is(err, context.Canceled):
		return withErrorDetail(codes.Canceled, sentinelContextCanceled, message)
	case errors.Is(err, context.DeadlineExceeded):
		return withErrorDetail(codes.DeadlineExceeded, sentinelContextDeadline, message)
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return status.Error(st.Code(), redactSecrets(st.Message(), resolved))
	}
	return status.Error(codes.Internal, message)
}

func withErrorDetail(code codes.Code, sentinel, message string) error {
	st := status.New(code, message)
	if detailed, err := st.WithDetails(&proto.ErrorDetail{Code: sentinel, Message: message}); err == nil {
		st = detailed
	}
	return st.Err()
}

func redactSecrets(message string, resolved map[string]string) string {
	if message == "" || len(resolved) == 0 {
		return message
	}
	for _, secret := range resolved {
		if secret == "" {
			continue
		}
		message = strings.ReplaceAll(message, secret, "[REDACTED]")
	}
	return message
}

func fromStatusError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, spi.ErrNibRequired) || errors.Is(err, plugin.ErrSecretNotFound) ||
		errors.Is(err, ErrUnimplemented) {
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, detail := range st.Details() {
		if ed, ok := detail.(*proto.ErrorDetail); ok {
			if mapped := sentinelFromDetail(ed); mapped != nil {
				return mapped
			}
		}
	}
	return sentinelFromCode(st)
}

func sentinelFromDetail(ed *proto.ErrorDetail) error {
	switch ed.Code {
	case sentinelNibRequired:
		return &mappedError{sentinel: spi.ErrNibRequired, code: codes.FailedPrecondition, message: ed.Message}
	case sentinelSecretNotFound:
		return &mappedError{sentinel: plugin.ErrSecretNotFound, code: codes.NotFound, message: ed.Message}
	case sentinelContextCanceled:
		return &mappedError{sentinel: context.Canceled, code: codes.Canceled, message: ed.Message}
	case sentinelContextDeadline:
		return &mappedError{sentinel: context.DeadlineExceeded, code: codes.DeadlineExceeded, message: ed.Message}
	default:
		return nil
	}
}

func fromStatusErrorWithSecrets(err error, resolved map[string]string) error {
	mapped := fromStatusError(err)
	if mapped == nil || len(resolved) == 0 {
		return mapped
	}
	var typed *mappedError
	if errors.As(mapped, &typed) {
		clone := *typed
		clone.message = redactSecrets(typed.message, resolved)
		return &clone
	}
	if errors.Is(mapped, context.Canceled) || errors.Is(mapped, context.DeadlineExceeded) {
		return &redactedError{err: mapped, message: redactSecrets(mapped.Error(), resolved)}
	}
	if st, ok := status.FromError(mapped); ok {
		return status.Error(st.Code(), redactSecrets(st.Message(), resolved))
	}
	return &redactedError{err: mapped, message: redactSecrets(mapped.Error(), resolved)}
}

type redactedError struct {
	err     error
	message string
}

func (e *redactedError) Error() string { return e.message }

func (e *redactedError) Unwrap() error { return e.err }

func sentinelFromCode(st *status.Status) error {
	switch st.Code() {
	case codes.Canceled:
		return &mappedError{sentinel: context.Canceled, code: codes.Canceled, message: st.Message()}
	case codes.DeadlineExceeded:
		return &mappedError{sentinel: context.DeadlineExceeded, code: codes.DeadlineExceeded, message: st.Message()}
	case codes.Unimplemented:
		return &mappedError{sentinel: ErrUnimplemented, code: codes.Unimplemented, message: st.Message()}
	default:
		return st.Err()
	}
}

func encodeBlockSchemas(schemas []plugin.BlockSchema) ([]*proto.BlockSchema, error) {
	if len(schemas) == 0 {
		return nil, nil
	}
	out := make([]*proto.BlockSchema, 0, len(schemas))
	for _, schema := range schemas {
		encoded, err := encodeBlockSchema(schema)
		if err != nil {
			return nil, err
		}
		out = append(out, encoded)
	}
	return out, nil
}

func encodeBlockSchema(schema plugin.BlockSchema) (*proto.BlockSchema, error) {
	attrs, err := encodeAttrSchemas(schema.Attributes)
	if err != nil {
		return nil, err
	}
	outputs, err := encodeOutputTypes(schema.Outputs)
	if err != nil {
		return nil, err
	}
	return &proto.BlockSchema{
		Kind:              string(schema.Kind),
		Provider:          schema.Provider,
		TypeName:          schema.TypeName,
		Execution:         string(schema.Execution),
		Idempotency:       string(schema.Idempotency),
		MaxTimeoutNs:      int64(schema.MaxTimeout),
		Attributes:        attrs,
		Outputs:           outputs,
		OutputAnswers:     encodeOutputAnswers(schema.OutputAnswers),
		DynamicAnswerAttr: schema.DynamicAnswerAttr,
		DynamicAnswerKind: string(schema.DynamicAnswerKind),
	}, nil
}

func encodeAttrSchemas(attrs map[string]plugin.AttrSchema) (map[string]*proto.AttrSchema, error) {
	if len(attrs) == 0 {
		return nil, nil
	}
	out := make(map[string]*proto.AttrSchema, len(attrs))
	for _, name := range sortedMapKeys(attrs) {
		attr := attrs[name]
		raw, err := encodeCtyType(attr.Type)
		if err != nil {
			return nil, fmt.Errorf("rpc: attribute %q: %w", name, err)
		}
		out[name] = &proto.AttrSchema{
			Name:        attr.Name,
			CtyTypeJson: raw,
			Required:    attr.Required,
			SecretRef:   attr.SecretRef,
		}
	}
	return out, nil
}

func encodeOutputTypes(outputs map[string]cty.Type) (map[string][]byte, error) {
	if len(outputs) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(outputs))
	for _, name := range sortedMapKeys(outputs) {
		typ := outputs[name]
		raw, err := encodeCtyType(typ)
		if err != nil {
			return nil, fmt.Errorf("rpc: output %q: %w", name, err)
		}
		out[name] = raw
	}
	return out, nil
}

func encodeOutputAnswers(answers map[string]plugin.AnswerKind) map[string]string {
	if len(answers) == 0 {
		return nil
	}
	out := make(map[string]string, len(answers))
	for name, kind := range answers {
		out[name] = string(kind)
	}
	return out
}

func decodeBlockSchemas(pbs []*proto.BlockSchema) ([]plugin.BlockSchema, error) {
	if len(pbs) == 0 {
		return nil, nil
	}
	out := make([]plugin.BlockSchema, 0, len(pbs))
	for _, pb := range pbs {
		if pb == nil {
			return nil, errors.New("rpc: nil block schema")
		}
		schema, err := decodeBlockSchema(pb)
		if err != nil {
			return nil, err
		}
		out = append(out, schema)
	}
	return out, nil
}

func decodeBlockSchema(pb *proto.BlockSchema) (plugin.BlockSchema, error) {
	attrs, err := decodeAttrSchemas(pb.Attributes)
	if err != nil {
		return plugin.BlockSchema{}, err
	}
	outputs, err := decodeOutputTypes(pb.Outputs)
	if err != nil {
		return plugin.BlockSchema{}, err
	}
	return plugin.BlockSchema{
		Kind:              plugin.BlockKind(pb.Kind),
		Provider:          pb.Provider,
		TypeName:          pb.TypeName,
		Execution:         plugin.ExecutionClass(pb.Execution),
		Idempotency:       plugin.IdempotencyClass(pb.Idempotency),
		MaxTimeout:        time.Duration(pb.MaxTimeoutNs),
		Attributes:        attrs,
		Outputs:           outputs,
		OutputAnswers:     decodeOutputAnswers(pb.OutputAnswers),
		DynamicAnswerAttr: pb.DynamicAnswerAttr,
		DynamicAnswerKind: plugin.AnswerKind(pb.DynamicAnswerKind),
	}, nil
}

func decodeAttrSchemas(attrs map[string]*proto.AttrSchema) (map[string]plugin.AttrSchema, error) {
	if len(attrs) == 0 {
		return nil, nil
	}
	out := make(map[string]plugin.AttrSchema, len(attrs))
	for _, name := range sortedMapKeys(attrs) {
		pb := attrs[name]
		if pb == nil {
			return nil, fmt.Errorf("rpc: attribute %q is nil", name)
		}
		typ, err := decodeCtyType(pb.CtyTypeJson)
		if err != nil {
			return nil, fmt.Errorf("rpc: attribute %q: %w", name, err)
		}
		out[name] = plugin.AttrSchema{
			Name:      pb.Name,
			Type:      typ,
			Required:  pb.Required,
			SecretRef: pb.SecretRef,
		}
	}
	return out, nil
}

func decodeOutputTypes(outputs map[string][]byte) (map[string]cty.Type, error) {
	if len(outputs) == 0 {
		return nil, nil
	}
	out := make(map[string]cty.Type, len(outputs))
	for _, name := range sortedMapKeys(outputs) {
		raw := outputs[name]
		typ, err := decodeCtyType(raw)
		if err != nil {
			return nil, fmt.Errorf("rpc: output %q: %w", name, err)
		}
		out[name] = typ
	}
	return out, nil
}

func decodeOutputAnswers(answers map[string]string) map[string]plugin.AnswerKind {
	if len(answers) == 0 {
		return nil
	}
	out := make(map[string]plugin.AnswerKind, len(answers))
	for name, kind := range answers {
		out[name] = plugin.AnswerKind(kind)
	}
	return out
}

func encodeCtyType(t cty.Type) ([]byte, error) {
	if t == cty.NilType {
		return nil, errors.New("rpc: cannot encode nil cty type")
	}
	raw, err := t.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("rpc: encode cty type: %w", err)
	}
	return raw, nil
}

func decodeCtyType(raw []byte) (cty.Type, error) {
	if len(raw) == 0 {
		return cty.NilType, errors.New("rpc: cty_type_json is empty")
	}
	var typ cty.Type
	if err := json.Unmarshal(raw, &typ); err != nil {
		return cty.NilType, fmt.Errorf("rpc: decode cty_type_json: %w", err)
	}
	if typ == cty.NilType {
		return cty.NilType, errors.New("rpc: cty_type_json decoded to nil type")
	}
	return typ, nil
}

func deriveConfigSecretKeys(schemas []plugin.BlockSchema) []string {
	seen := make(map[string]struct{})
	for _, schema := range schemas {
		for key, attr := range schema.Attributes {
			if !attr.SecretRef {
				continue
			}
			name := attr.Name
			if name == "" {
				name = key
			}
			seen[name] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func encodeTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func decodeTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	t := ts.AsTime()
	if t.IsZero() {
		return time.Time{}
	}
	return t
}

func encodeTimePtr(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func decodeTimePtr(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	if t.IsZero() {
		zero := time.Time{}
		return &zero
	}
	return &t
}

func encodeCausal(c plugin.CausalEnvelope) *proto.CausalEnvelope {
	return &proto.CausalEnvelope{
		ResourceKey:      c.ResourceKey,
		EventId:          c.EventID,
		OperationId:      c.OperationID,
		PlanRevision:     c.PlanRevision,
		SnapshotRevision: c.SnapshotRevision,
		AuthzEpoch:       c.AuthzEpoch,
	}
}

func decodeCausal(pb *proto.CausalEnvelope) plugin.CausalEnvelope {
	if pb == nil {
		return plugin.CausalEnvelope{}
	}
	return plugin.CausalEnvelope{
		ResourceKey:      pb.ResourceKey,
		EventID:          pb.EventId,
		OperationID:      pb.OperationId,
		PlanRevision:     pb.PlanRevision,
		SnapshotRevision: pb.SnapshotRevision,
		AuthzEpoch:       pb.AuthzEpoch,
	}
}

func encodeCollectorSpec(spec plugin.CollectorSpec) *proto.CollectorSpec {
	return &proto.CollectorSpec{
		Id:             spec.ID,
		Provider:       spec.Provider,
		SignalType:     spec.SignalType,
		Execution:      string(spec.Execution),
		Guarantee:      string(spec.Guarantee),
		PollIntervalNs: int64(spec.PollInterval),
		ConfigJson:     cloneBytes(spec.ConfigJSON),
	}
}

func decodeCollectorSpec(pb *proto.CollectorSpec) plugin.CollectorSpec {
	if pb == nil {
		return plugin.CollectorSpec{}
	}
	return plugin.CollectorSpec{
		ID:           pb.Id,
		Provider:     pb.Provider,
		SignalType:   pb.SignalType,
		Execution:    plugin.ExecutionClass(pb.Execution),
		Guarantee:    plugin.DeliveryGuarantee(pb.Guarantee),
		PollInterval: time.Duration(pb.PollIntervalNs),
		ConfigJSON:   cloneBytes(pb.ConfigJson),
	}
}

func encodeEventEnvelopes(events []plugin.EventEnvelope) []*proto.EventEnvelope {
	if len(events) == 0 {
		return nil
	}
	out := make([]*proto.EventEnvelope, 0, len(events))
	for _, event := range events {
		out = append(out, encodeEventEnvelope(event))
	}
	return out
}

func encodeEventEnvelope(event plugin.EventEnvelope) *proto.EventEnvelope {
	return &proto.EventEnvelope{
		EventId:      event.EventID,
		RootEventIds: slices.Clone(event.RootEventIDs),
		EvidenceKey:  event.EvidenceKey,
		OccurredAt:   encodeTimePtr(event.OccurredAt),
		ObservedAt:   encodeTime(event.ObservedAt),
		IngestedAt:   encodeTime(event.IngestedAt),
		SignalType:   event.SignalType,
		SignalName:   event.SignalName,
		ResourceKey:  event.ResourceKey,
		Payload:      cloneBytes(event.Payload),
		PayloadRef:   event.PayloadRef,
	}
}

func decodeEventEnvelopes(pbs []*proto.EventEnvelope) []plugin.EventEnvelope {
	if len(pbs) == 0 {
		return nil
	}
	out := make([]plugin.EventEnvelope, 0, len(pbs))
	for _, pb := range pbs {
		if pb == nil {
			continue
		}
		out = append(out, decodeEventEnvelope(pb))
	}
	return out
}

func decodeEventEnvelope(pb *proto.EventEnvelope) plugin.EventEnvelope {
	return plugin.EventEnvelope{
		EventID:      pb.EventId,
		RootEventIDs: slices.Clone(pb.RootEventIds),
		EvidenceKey:  pb.EvidenceKey,
		OccurredAt:   decodeTimePtr(pb.OccurredAt),
		ObservedAt:   decodeTime(pb.ObservedAt),
		IngestedAt:   decodeTime(pb.IngestedAt),
		SignalType:   pb.SignalType,
		SignalName:   pb.SignalName,
		ResourceKey:  pb.ResourceKey,
		Payload:      cloneBytes(pb.Payload),
		PayloadRef:   pb.PayloadRef,
	}
}

func encodeActionRequest(req plugin.ActionRequest) *proto.ActionRequest {
	return &proto.ActionRequest{
		Causal:      encodeCausal(req.Causal),
		Provider:    req.Provider,
		ActionType:  req.ActionType,
		Idempotency: string(req.Idempotency),
		Execution:   string(req.Execution),
		TimeoutNs:   int64(req.Timeout),
		PayloadJson: cloneBytes(req.PayloadJSON),
	}
}

func decodeActionRequest(pb *proto.ActionRequest) plugin.ActionRequest {
	if pb == nil {
		return plugin.ActionRequest{}
	}
	return plugin.ActionRequest{
		Causal:      decodeCausal(pb.Causal),
		Provider:    pb.Provider,
		ActionType:  pb.ActionType,
		Idempotency: plugin.IdempotencyClass(pb.Idempotency),
		Execution:   plugin.ExecutionClass(pb.Execution),
		Timeout:     time.Duration(pb.TimeoutNs),
		PayloadJSON: cloneBytes(pb.PayloadJson),
	}
}

func encodeActionReceipt(receipt plugin.ActionReceipt) *proto.ActionReceipt {
	return &proto.ActionReceipt{
		OperationId:  receipt.OperationID,
		Status:       string(receipt.Status),
		RemoteRef:    receipt.RemoteRef,
		ErrorMessage: receipt.ErrorMessage,
		ObservedAt:   encodeTime(receipt.ObservedAt),
	}
}

func decodeActionReceipt(pb *proto.ActionReceipt) plugin.ActionReceipt {
	if pb == nil {
		return plugin.ActionReceipt{}
	}
	return plugin.ActionReceipt{
		OperationID:  pb.OperationId,
		Status:       plugin.ActionStatus(pb.Status),
		RemoteRef:    pb.RemoteRef,
		ErrorMessage: pb.ErrorMessage,
		ObservedAt:   decodeTime(pb.ObservedAt),
	}
}

func encodeJudgeRequest(req plugin.JudgeRequest) *proto.JudgeRequest {
	return &proto.JudgeRequest{
		OperationId: req.OperationID,
		Provider:    req.Provider,
		JudgeType:   req.JudgeType,
		Kind:        string(req.Kind),
		Model:       req.Model,
		Execution:   string(req.Execution),
		TimeoutNs:   int64(req.Timeout),
		Text:        req.Text,
		Criteria:    req.Criteria,
		Options:     slices.Clone(req.Options),
		Questions:   cloneStringMap(req.Questions),
		Causal:      encodeCausal(req.Causal),
	}
}

func decodeJudgeRequest(pb *proto.JudgeRequest) plugin.JudgeRequest {
	if pb == nil {
		return plugin.JudgeRequest{}
	}
	return plugin.JudgeRequest{
		OperationID: pb.OperationId,
		Provider:    pb.Provider,
		JudgeType:   pb.JudgeType,
		Kind:        plugin.JudgeKind(pb.Kind),
		Model:       pb.Model,
		Execution:   plugin.ExecutionClass(pb.Execution),
		Timeout:     time.Duration(pb.TimeoutNs),
		Text:        pb.Text,
		Criteria:    pb.Criteria,
		Options:     slices.Clone(pb.Options),
		Questions:   cloneStringMap(pb.Questions),
		Causal:      decodeCausal(pb.Causal),
	}
}

func encodeJudgeResultEnvelope(env plugin.JudgeResultEnvelope) (*proto.JudgeResultEnvelope, error) {
	promptTokens, err := narrowInt32("prompt tokens", env.PromptTokens)
	if err != nil {
		return nil, err
	}
	completionTokens, err := narrowInt32("completion tokens", env.CompletionTokens)
	if err != nil {
		return nil, err
	}
	return &proto.JudgeResultEnvelope{
		OperationId:      env.OperationID,
		Model:            env.Model,
		Outcome:          string(env.Outcome),
		Answer:           encodeJudgeAnswer(env.Answer),
		ErrorMessage:     env.ErrorMessage,
		LatencyMs:        env.LatencyMS,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUsd:          env.CostUSD,
		ObservedAt:       encodeTime(env.ObservedAt),
	}, nil
}

func decodeJudgeResultEnvelope(pb *proto.JudgeResultEnvelope) plugin.JudgeResultEnvelope {
	if pb == nil {
		return plugin.JudgeResultEnvelope{}
	}
	return plugin.JudgeResultEnvelope{
		OperationID:      pb.OperationId,
		Model:            pb.Model,
		Outcome:          plugin.JudgeOutcome(pb.Outcome),
		Answer:           decodeJudgeAnswer(pb.Answer),
		ErrorMessage:     pb.ErrorMessage,
		LatencyMS:        pb.LatencyMs,
		PromptTokens:     int(pb.PromptTokens),
		CompletionTokens: int(pb.CompletionTokens),
		CostUSD:          pb.CostUsd,
		ObservedAt:       decodeTime(pb.ObservedAt),
	}
}

func encodeJudgeAnswer(answer *plugin.JudgeAnswer) *proto.JudgeAnswer {
	if answer == nil {
		return nil
	}
	out := &proto.JudgeAnswer{}
	if answer.Prob != nil {
		out.Prob = &proto.ProbAnswer{Prob: answer.Prob.Prob, Probs: cloneFloatMap(answer.Prob.Probs)}
	}
	if answer.Class != nil {
		out.Class = &proto.ClassAnswer{
			Distribution: cloneFloatMap(answer.Class.Distribution),
			TopLabel:     answer.Class.TopLabel,
		}
	}
	if answer.Score != nil {
		out.Score = &proto.ScoreAnswer{
			Kind:         string(answer.Score.Kind),
			Value:        answer.Score.Value,
			Confidence:   answer.Score.Confidence,
			Distribution: cloneFloatMap(answer.Score.Distribution),
		}
	}
	return out
}

func decodeJudgeAnswer(pb *proto.JudgeAnswer) *plugin.JudgeAnswer {
	if pb == nil {
		return nil
	}
	out := &plugin.JudgeAnswer{}
	if pb.Prob != nil {
		out.Prob = &plugin.ProbAnswer{Prob: pb.Prob.Prob, Probs: cloneFloatMap(pb.Prob.Probs)}
	}
	if pb.Class != nil {
		out.Class = &plugin.ClassAnswer{
			Distribution: cloneFloatMap(pb.Class.Distribution),
			TopLabel:     pb.Class.TopLabel,
		}
	}
	if pb.Score != nil {
		out.Score = &plugin.ScoreAnswer{
			Kind:         plugin.ScoreKind(pb.Score.Kind),
			Value:        pb.Score.Value,
			Confidence:   pb.Score.Confidence,
			Distribution: cloneFloatMap(pb.Score.Distribution),
		}
	}
	return out
}

func encodeTaskInvocation(req plugin.TaskInvocation) *proto.TaskInvocation {
	return &proto.TaskInvocation{
		OperationId: req.OperationID,
		Provider:    req.Provider,
		TaskType:    req.TaskType,
		Execution:   string(req.Execution),
		TimeoutNs:   int64(req.Timeout),
		PayloadJson: cloneBytes(req.PayloadJSON),
		Causal:      encodeCausal(req.Causal),
	}
}

func decodeTaskInvocation(pb *proto.TaskInvocation) plugin.TaskInvocation {
	if pb == nil {
		return plugin.TaskInvocation{}
	}
	return plugin.TaskInvocation{
		OperationID: pb.OperationId,
		Provider:    pb.Provider,
		TaskType:    pb.TaskType,
		Execution:   plugin.ExecutionClass(pb.Execution),
		Timeout:     time.Duration(pb.TimeoutNs),
		PayloadJSON: cloneBytes(pb.PayloadJson),
		Causal:      decodeCausal(pb.Causal),
	}
}

func encodeTaskOutcome(outcome plugin.TaskOutcome) *proto.TaskOutcome {
	return &proto.TaskOutcome{
		OperationId:  outcome.OperationID,
		Status:       string(outcome.Status),
		OutputJson:   cloneBytes(outcome.OutputJSON),
		ErrorMessage: outcome.ErrorMessage,
		ObservedAt:   encodeTime(outcome.ObservedAt),
	}
}

func decodeTaskOutcome(pb *proto.TaskOutcome) plugin.TaskOutcome {
	if pb == nil {
		return plugin.TaskOutcome{}
	}
	return plugin.TaskOutcome{
		OperationID:  pb.OperationId,
		Status:       plugin.ActionStatus(pb.Status),
		OutputJSON:   cloneBytes(pb.OutputJson),
		ErrorMessage: pb.ErrorMessage,
		ObservedAt:   decodeTime(pb.ObservedAt),
	}
}

func cloneBytes(raw []byte) []byte {
	if raw == nil {
		return nil
	}
	return slices.Clone(raw)
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneFloatMap(in map[string]float64) map[string]float64 {
	if in == nil {
		return nil
	}
	out := make(map[string]float64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func sortedMapKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func narrowInt32(name string, value int) (int32, error) {
	if value < -1<<31 || value > 1<<31-1 {
		return 0, fmt.Errorf("rpc: %s %d overflows int32", name, value)
	}
	return int32(value), nil
}
