package nibadapter

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	nibprovider "github.com/lonegunmanb/nerv/providers/nib"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
)

const (
	kindEvalBuild              = "nerv.eval.build"
	evalCacheActorType         = "eval_cache"
	evalCacheStateKey          = "record"
	maxEvalBuildTimeout        = 120 * time.Second
	evalArtifactFallbackPrefix = "eval-artifact://"
)

// EvalArtifactRecord is the durable mapping from a deterministic build cache
// key to the compiled artifact reference used by offline run tasks.
type EvalArtifactRecord struct {
	CacheKey         string `json:"cache_key"`
	ArtifactRef      string `json:"artifact_ref"`
	Lang             string `json:"lang,omitempty"`
	ToolchainVersion string `json:"toolchain_version,omitempty"`
	TargetTriple     string `json:"target_triple,omitempty"`
	Profile          string `json:"profile,omitempty"`
}

type evalBuildCall struct {
	done chan struct{}
	rec  EvalArtifactRecord
	err  error
}

// EvalArtifactCache deduplicates concurrent compilation requests and optionally
// persists successful artifact references in a store.Store.
type EvalArtifactCache struct {
	mu       sync.Mutex
	store    store.Store
	mem      map[string]EvalArtifactRecord
	inflight map[string]*evalBuildCall
}

func newEvalArtifactCache(st store.Store) *EvalArtifactCache {
	if isNilInterface(st) {
		st = nil
	}
	return &EvalArtifactCache{
		store:    st,
		mem:      make(map[string]EvalArtifactRecord),
		inflight: make(map[string]*evalBuildCall),
	}
}

// PrewarmCodeEval validates a code-evaluation payload, resolves its build cache
// key, and compiles it through nib at most once per concurrent cache miss.
func (a *Adapter) PrewarmCodeEval(ctx context.Context, taskType string, payloadJSON []byte) (EvalArtifactRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return EvalArtifactRecord{}, err
	}
	spec, err := nibprovider.ParseCodeEvalSpec(taskType, payloadJSON)
	if err != nil {
		return EvalArtifactRecord{}, err
	}
	cacheKey, err := nibprovider.ComputeBuildCacheKey(spec)
	if err != nil {
		return EvalArtifactRecord{}, err
	}
	if a == nil || a.evalCache == nil {
		return EvalArtifactRecord{}, errors.New("nibadapter: eval artifact cache is not initialized")
	}
	return a.evalCache.getOrBuild(ctx, cacheKey, func(buildCtx context.Context) (EvalArtifactRecord, error) {
		return a.buildEvalArtifact(buildCtx, spec, cacheKey)
	})
}

func (c *EvalArtifactCache) getOrBuild(ctx context.Context, cacheKey string, build func(context.Context) (EvalArtifactRecord, error)) (EvalArtifactRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return EvalArtifactRecord{}, err
	}
	if rec, ok := c.memRecord(cacheKey); ok {
		return rec, nil
	}
	if c.store != nil {
		rec, ok, err := c.loadPersistent(ctx, cacheKey)
		if err != nil {
			return EvalArtifactRecord{}, err
		}
		if ok {
			c.remember(cacheKey, rec)
			return rec, nil
		}
	}

	c.mu.Lock()
	if rec, ok := c.mem[cacheKey]; ok {
		c.mu.Unlock()
		return rec, nil
	}
	if call, ok := c.inflight[cacheKey]; ok {
		c.mu.Unlock()
		return waitEvalBuild(ctx, call)
	}
	call := &evalBuildCall{done: make(chan struct{})}
	c.inflight[cacheKey] = call
	c.mu.Unlock()

	go c.runBuild(ctx, cacheKey, call, build)
	return waitEvalBuild(ctx, call)
}

func (c *EvalArtifactCache) runBuild(parent context.Context, cacheKey string, call *evalBuildCall, build func(context.Context) (EvalArtifactRecord, error)) {
	buildCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), maxEvalBuildTimeout)
	defer cancel()

	var rec EvalArtifactRecord
	var err error
	defer func() {
		if recovered := recover(); recovered != nil {
			rec = EvalArtifactRecord{}
			err = fmt.Errorf("nibadapter: eval build panic: %v", recovered)
		}
		if err == nil {
			rec.CacheKey = cacheKey
			if strings.TrimSpace(rec.ArtifactRef) == "" {
				rec = EvalArtifactRecord{}
				err = errors.New("nibadapter: eval build returned an empty artifact reference")
			} else if persistErr := c.persist(buildCtx, cacheKey, rec); persistErr != nil {
				rec = EvalArtifactRecord{}
				err = persistErr
			} else {
				c.remember(cacheKey, rec)
			}
		}
		call.rec = rec
		call.err = err
		c.mu.Lock()
		if c.inflight[cacheKey] == call {
			delete(c.inflight, cacheKey)
		}
		c.mu.Unlock()
		close(call.done)
	}()

	rec, err = build(buildCtx)
}

func waitEvalBuild(ctx context.Context, call *evalBuildCall) (EvalArtifactRecord, error) {
	select {
	case <-call.done:
		return call.rec, call.err
	case <-ctx.Done():
		return EvalArtifactRecord{}, ctx.Err()
	}
}

func (c *EvalArtifactCache) memRecord(cacheKey string) (EvalArtifactRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, ok := c.mem[cacheKey]
	return rec, ok
}

func (c *EvalArtifactCache) remember(cacheKey string, rec EvalArtifactRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mem[cacheKey] = rec
}

func (c *EvalArtifactCache) loadPersistent(ctx context.Context, cacheKey string) (EvalArtifactRecord, bool, error) {
	if c.store == nil {
		return EvalArtifactRecord{}, false, nil
	}
	state, err := c.store.StateManager(evalCacheActorType, cacheKey)
	if err != nil {
		return EvalArtifactRecord{}, false, fmt.Errorf("nibadapter: open eval cache state: %w", err)
	}
	exists, err := state.Contains(ctx, evalCacheStateKey)
	if err != nil {
		return EvalArtifactRecord{}, false, fmt.Errorf("nibadapter: probe eval cache state: %w", err)
	}
	if !exists {
		return EvalArtifactRecord{}, false, nil
	}
	var rec EvalArtifactRecord
	if err := state.Get(ctx, evalCacheStateKey, &rec); err != nil {
		return EvalArtifactRecord{}, false, fmt.Errorf("nibadapter: read eval cache state: %w", err)
	}
	if rec.CacheKey != cacheKey || strings.TrimSpace(rec.ArtifactRef) == "" {
		return EvalArtifactRecord{}, false, nil
	}
	return rec, true, nil
}

func (c *EvalArtifactCache) persist(ctx context.Context, cacheKey string, rec EvalArtifactRecord) error {
	if c.store == nil {
		return nil
	}
	state, err := c.store.StateManager(evalCacheActorType, cacheKey)
	if err != nil {
		return fmt.Errorf("nibadapter: open eval cache state: %w", err)
	}
	if err := state.Set(ctx, evalCacheStateKey, rec); err != nil {
		return fmt.Errorf("nibadapter: stage eval cache state: %w", err)
	}
	if err := state.Save(ctx); err != nil {
		return fmt.Errorf("nibadapter: save eval cache state: %w", err)
	}
	return nil
}

func isCodeEvalTaskType(taskType string) bool {
	switch strings.TrimSpace(taskType) {
	case nibprovider.TaskGoEval, nibprovider.TaskRustEval:
		return true
	default:
		return false
	}
}

type evalBuildPayload struct {
	Phase            string         `json:"phase"`
	CacheKey         string         `json:"cache_key"`
	AttemptNonce     string         `json:"attempt_nonce"`
	CanonicalTaskID  string         `json:"canonical_task_id"`
	WireTaskID       string         `json:"wire_task_id"`
	OperationID      string         `json:"operation_id"`
	Lang             string         `json:"lang"`
	Code             string         `json:"code"`
	GoMod            string         `json:"go_mod,omitempty"`
	GoSum            string         `json:"go_sum,omitempty"`
	CargoToml        string         `json:"cargo_toml,omitempty"`
	CargoLock        string         `json:"cargo_lock,omitempty"`
	ToolchainVersion string         `json:"toolchain_version"`
	TargetTriple     string         `json:"target_triple"`
	Profile          string         `json:"profile,omitempty"`
	Input            map[string]any `json:"input"`
	CacheMounts      []string       `json:"cache_mounts"`
	VerifyLockfile   bool           `json:"verify_lockfile"`
	InternalProxy    bool           `json:"internal_proxy"`
	Network          string         `json:"network"`
	Offline          bool           `json:"offline"`
	Frozen           bool           `json:"frozen"`
	ReadOnlyFS       bool           `json:"read_only_fs"`
	TimeoutMS        int64          `json:"timeout_ms"`
}

type evalRunPayload struct {
	Phase              string                  `json:"phase"`
	CacheKey           string                  `json:"cache_key"`
	ArtifactRef        string                  `json:"artifact_ref"`
	CanonicalTaskID    string                  `json:"canonical_task_id"`
	WireTaskID         string                  `json:"wire_task_id"`
	OperationID        string                  `json:"operation_id"`
	Provider           string                  `json:"provider"`
	TaskType           string                  `json:"task_type"`
	SubType            string                  `json:"subtype"`
	Execution          string                  `json:"execution"`
	Lang               string                  `json:"lang"`
	Code               string                  `json:"code"`
	GoMod              string                  `json:"go_mod,omitempty"`
	GoSum              string                  `json:"go_sum,omitempty"`
	CargoToml          string                  `json:"cargo_toml,omitempty"`
	CargoLock          string                  `json:"cargo_lock,omitempty"`
	ToolchainVersion   string                  `json:"toolchain_version"`
	TargetTriple       string                  `json:"target_triple"`
	Profile            string                  `json:"profile,omitempty"`
	Input              map[string]any          `json:"input"`
	Network            string                  `json:"network"`
	Offline            bool                    `json:"offline"`
	Frozen             bool                    `json:"frozen"`
	ReadOnlyFS         bool                    `json:"read_only_fs"`
	TimeoutMS          int64                   `json:"timeout_ms"`
	DeadlineUnixMillis int64                   `json:"deadline_unix_ms"`
	Causal             protocol.CausalEnvelope `json:"causal"`
}

func (a *Adapter) buildEvalArtifact(ctx context.Context, spec nibprovider.CodeEvalSpec, cacheKey string) (EvalArtifactRecord, error) {
	nonce, err := newEvalBuildNonce()
	if err != nil {
		return EvalArtifactRecord{}, err
	}
	operationID := cacheKey + "-" + nonce
	canonicalID := DeterministicTaskID(kindEvalBuild, operationID)
	wireID := NativeTaskID(kindEvalBuild, operationID)
	payload := evalBuildPayload{
		Phase:            "compile",
		CacheKey:         cacheKey,
		AttemptNonce:     nonce,
		CanonicalTaskID:  canonicalID,
		WireTaskID:       wireID,
		OperationID:      operationID,
		Lang:             spec.Lang,
		Code:             spec.Code,
		GoMod:            spec.GoMod,
		GoSum:            spec.GoSum,
		CargoToml:        spec.CargoToml,
		CargoLock:        spec.CargoLock,
		ToolchainVersion: spec.ToolchainVersion,
		TargetTriple:     spec.TargetTriple,
		Profile:          spec.Profile,
		Input:            spec.Input,
		CacheMounts:      evalCacheMounts(spec.Lang),
		VerifyLockfile:   true,
		InternalProxy:    true,
		Network:          "internal_proxy",
		Offline:          false,
		Frozen:           false,
		ReadOnlyFS:       false,
		TimeoutMS:        maxEvalBuildTimeout.Milliseconds(),
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return EvalArtifactRecord{}, fmt.Errorf("nibadapter: encode eval build payload: %w", err)
	}
	taskSpec := nibmodel.TaskSpec{
		TaskID:              wireID,
		Owner:               nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindEvalBuild, ID: operationID},
		Executor:            nervExecutor,
		Generation:          taskGeneration,
		Resources:           nibmodel.ResourceRequest{Tolerations: []string{TolerationDedicatedNerv}},
		Payload:             json.RawMessage(encoded),
		RequeueOnWorkerLoss: ptrBool(true),
		TaskKind:            kindEvalBuild,
	}
	execCtx, cancel := context.WithTimeout(ctx, maxEvalBuildTimeout)
	defer cancel()
	_, rejected, submitErr := submitTask(execCtx, a.transport, wireID, taskSpec)
	if submitErr != nil {
		if rejected {
			return EvalArtifactRecord{}, submitErr
		}
		cleanupErr := (&NibTaskRunner{adapter: a}).cancelTaskBounded(ctx, wireID, taskGeneration, "eval build submission outcome ambiguous or expired")
		return EvalArtifactRecord{}, errors.Join(submitErr, cleanupErr)
	}
	return a.pollEvalBuild(execCtx, ctx, wireID, cacheKey, spec)
}

func (a *Adapter) pollEvalBuild(execCtx, parent context.Context, wireID, cacheKey string, spec nibprovider.CodeEvalSpec) (EvalArtifactRecord, error) {
	for {
		snapshot, getErr := a.transport.GetTask(execCtx, wireID)
		if getErr != nil {
			if execCtx.Err() != nil {
				cleanupErr := (&NibTaskRunner{adapter: a}).cancelTaskBounded(parent, wireID, taskGeneration, "eval build deadline exceeded")
				return EvalArtifactRecord{}, errors.Join(execCtx.Err(), getErr, cleanupErr)
			}
			return EvalArtifactRecord{}, fmt.Errorf("nibadapter: poll eval build %q: %w", wireID, getErr)
		}
		if snapshot == nil {
			return EvalArtifactRecord{}, fmt.Errorf("nibadapter: poll eval build %q: nil snapshot", wireID)
		}
		if !snapshot.Found {
			return EvalArtifactRecord{}, fmt.Errorf("nibadapter: poll eval build %q: task not found", wireID)
		}
		status := strings.ToUpper(strings.TrimSpace(string(snapshot.Status)))
		switch status {
		case "SUCCEEDED":
			artifactRef, err := a.extractEvalArtifactRef(execCtx, snapshot, cacheKey)
			if err != nil {
				return EvalArtifactRecord{}, err
			}
			return EvalArtifactRecord{
				CacheKey:         cacheKey,
				ArtifactRef:      artifactRef,
				Lang:             spec.Lang,
				ToolchainVersion: spec.ToolchainVersion,
				TargetTriple:     spec.TargetTriple,
				Profile:          spec.Profile,
			}, nil
		case "FAILED", "CANCELED", "CANCELLED", "CONFLICT":
			message := taskErrorMessage(snapshot)
			if message == "" {
				message = "nib eval build failed"
			}
			return EvalArtifactRecord{}, errors.New(message)
		case "QUEUED", "PENDING", "RUNNING", "CLAIMING", "LAUNCHING", "WAITING_DEPS", "PAUSING", "PAUSED", "WAITING_HUMAN", "DECISION_ANSWERED":
			if waitErr := waitPoll(execCtx, a.cfg.PollInterval); waitErr != nil {
				cleanupErr := (&NibTaskRunner{adapter: a}).cancelTaskBounded(parent, wireID, taskGeneration, "eval build deadline exceeded")
				return EvalArtifactRecord{}, errors.Join(waitErr, cleanupErr)
			}
		default:
			message := taskErrorMessage(snapshot)
			if message == "" {
				message = "nib eval build ended in status " + status
			}
			return EvalArtifactRecord{}, errors.New(message)
		}
	}
}

func (a *Adapter) extractEvalArtifactRef(ctx context.Context, snapshot *nibtask.GetTaskResp, cacheKey string) (string, error) {
	if snapshot == nil || snapshot.Terminal == nil {
		return "", errors.New("nibadapter: eval build succeeded without a terminal receipt")
	}
	if len(snapshot.Terminal.ArtifactRefs) > 0 {
		hasResult := false
		for _, ref := range snapshot.Terminal.ArtifactRefs {
			if ref.Name == resultArtifactFileName || ref.RelPath == resultArtifactFileName {
				hasResult = true
				break
			}
		}
		if hasResult {
			output, err := (&NibTaskRunner{adapter: a}).extractTaskOutput(ctx, snapshot)
			if err != nil {
				return "", err
			}
			if ref := parseEvalArtifactRef(output); ref != "" {
				return ref, nil
			}
			return evalArtifactFallbackPrefix + cacheKey, nil
		}
		for _, ref := range snapshot.Terminal.ArtifactRefs {
			switch {
			case strings.TrimSpace(ref.Digest) != "":
				return strings.TrimSpace(ref.Digest), nil
			case strings.TrimSpace(ref.BlobKey) != "":
				return strings.TrimSpace(ref.BlobKey), nil
			case strings.TrimSpace(ref.Name) != "":
				return strings.TrimSpace(ref.Name), nil
			}
		}
	}
	return evalArtifactFallbackPrefix + cacheKey, nil
}

func parseEvalArtifactRef(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '{' {
		var payload struct {
			ArtifactRef string `json:"artifact_ref"`
			Ref         string `json:"ref"`
			Digest      string `json:"digest"`
		}
		if err := json.Unmarshal(trimmed, &payload); err == nil {
			for _, candidate := range []string{payload.ArtifactRef, payload.Ref, payload.Digest} {
				if value := strings.TrimSpace(candidate); value != "" {
					return value
				}
			}
		}
		return ""
	}
	if trimmed[0] == '"' {
		var value string
		if err := json.Unmarshal(trimmed, &value); err == nil {
			return strings.TrimSpace(value)
		}
	}
	return strings.TrimSpace(string(trimmed))
}

func newEvalBuildNonce() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("nibadapter: generate eval build nonce: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func evalCacheMounts(lang string) []string {
	if lang == nibprovider.EvalLangRust {
		return []string{"cargo_home", "sccache"}
	}
	return []string{"gomodcache", "sccache"}
}

func (r *NibTaskRunner) runCodeEvalTask(ctx context.Context, req spi.TaskRequest, started time.Time, timeout time.Duration) (spi.TaskResult, error) {
	rec, err := r.adapter.PrewarmCodeEval(ctx, req.TaskType, req.PayloadJSON)
	if err != nil {
		return r.codeEvalContextResult(req.OperationID, started, err)
	}
	if err := ctx.Err(); err != nil {
		return r.codeEvalContextResult(req.OperationID, started, err)
	}
	if strings.TrimSpace(rec.ArtifactRef) == "" {
		err := errors.New("nibadapter: eval build produced an empty artifact reference")
		return r.result(req.OperationID, spi.TaskStatusFailed, nil, err.Error(), started), err
	}
	spec, err := nibprovider.ParseCodeEvalSpec(req.TaskType, req.PayloadJSON)
	if err != nil {
		return r.result(req.OperationID, spi.TaskStatusFailed, nil, err.Error(), started), err
	}
	canonicalID := DeterministicTaskID(kindTask, req.OperationID)
	wireID := NativeTaskID(kindTask, req.OperationID)
	payload := evalRunPayload{
		Phase:              "run",
		CacheKey:           rec.CacheKey,
		ArtifactRef:        rec.ArtifactRef,
		CanonicalTaskID:    canonicalID,
		WireTaskID:         wireID,
		OperationID:        req.OperationID,
		Provider:           req.Provider,
		TaskType:           req.TaskType,
		SubType:            req.Provider + "." + req.TaskType,
		Execution:          string(req.Execution),
		Lang:               spec.Lang,
		Code:               spec.Code,
		GoMod:              spec.GoMod,
		GoSum:              spec.GoSum,
		CargoToml:          spec.CargoToml,
		CargoLock:          spec.CargoLock,
		ToolchainVersion:   spec.ToolchainVersion,
		TargetTriple:       spec.TargetTriple,
		Profile:            spec.Profile,
		Input:              spec.Input,
		Network:            "none",
		Offline:            true,
		Frozen:             true,
		ReadOnlyFS:         true,
		TimeoutMS:          timeout.Milliseconds(),
		DeadlineUnixMillis: started.Add(timeout).UnixMilli(),
		Causal:             req.Causal,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return r.result(req.OperationID, spi.TaskStatusFailed, nil, err.Error(), started), err
	}
	taskSpec := nibmodel.TaskSpec{
		TaskID:              wireID,
		Owner:               nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindTask, ID: req.OperationID},
		Executor:            nervExecutor,
		Generation:          taskGeneration,
		Resources:           nibmodel.ResourceRequest{Tolerations: []string{TolerationDedicatedNerv}},
		Payload:             json.RawMessage(encoded),
		RequeueOnWorkerLoss: ptrBool(true),
		TaskKind:            kindTask,
	}
	if err := ctx.Err(); err != nil {
		return r.codeEvalContextResult(req.OperationID, started, err)
	}
	_, rejected, submitErr := submitTask(ctx, r.adapter.transport, wireID, taskSpec)
	if submitErr != nil {
		if rejected {
			return r.result(req.OperationID, spi.TaskStatusFailed, nil, submitErr.Error(), started), submitErr
		}
		cleanupErr := r.cancelTaskBounded(ctx, wireID, taskGeneration, "task submission outcome ambiguous or expired")
		combined := errors.Join(submitErr, cleanupErr)
		status := spi.TaskStatusFailed
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			status = spi.TaskStatusTimeout
		}
		return r.result(req.OperationID, status, nil, combined.Error(), started), combined
	}
	return r.waitTask(ctx, req.OperationID, wireID, started, ctx)
}

func (r *NibTaskRunner) codeEvalContextResult(operationID string, started time.Time, err error) (spi.TaskResult, error) {
	status := spi.TaskStatusFailed
	if errors.Is(err, context.DeadlineExceeded) {
		status = spi.TaskStatusTimeout
	}
	return r.result(operationID, status, nil, err.Error(), started), err
}
