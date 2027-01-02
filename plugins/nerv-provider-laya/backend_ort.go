//go:build cgo && onnx

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	ort "github.com/yalue/onnxruntime_go"
)

const ortLibraryEnvVar = "NERV_LAYA_ORT_LIBRARY"

func init() {
	ortBackendFactory = newORTBackend
}

var (
	ortEnvMu   sync.Mutex
	ortEnvRefs int
)

func acquireORTEnvironment() (func() error, error) {
	ortEnvMu.Lock()
	defer ortEnvMu.Unlock()
	if !ort.IsInitialized() {
		if library := strings.TrimSpace(os.Getenv(ortLibraryEnvVar)); library != "" {
			ort.SetSharedLibraryPath(library)
		}
		if err := ort.InitializeEnvironment(); err != nil {
			return nil, fmt.Errorf("laya: initialize onnxruntime: %w", err)
		}
	}
	ortEnvRefs++
	return func() error {
		ortEnvMu.Lock()
		defer ortEnvMu.Unlock()
		ortEnvRefs--
		if ortEnvRefs > 0 {
			return nil
		}
		ortEnvRefs = 0
		if !ort.IsInitialized() {
			return nil
		}
		return ort.DestroyEnvironment()
	}, nil
}

type ortInputSpec struct {
	name  string
	role  string
	dtype int
	shape []int64
}

// ORTBackend runs local mmBERT / ModernBERT style ONNX masked-language models
// through onnxruntime_go. All prompt IDs come from the selected tokenizer and
// the prepared rows are submitted without a second truncation pass.
type ORTBackend struct {
	session    *ort.DynamicAdvancedSession
	inputNames []string
	inputInfos []ortInputSpec
	outputInfo tensorMetadata
	outputName string
	tokenizer  *localTokenizer
	cfg        Config
	runs       *serializedCancellableRunner
	releaseEnv func() error
	closed     atomic.Bool

	// Compatibility fields for the offline sequence-builder surface and QC
	// prompt-budget repro. Production construction always populates tokenizer.
	vocab     map[string]int64
	vocabSize int64
	padID     int64
	unkID     int64
	clsID     int64
	sepID     int64
	maskID    int64
	posID     int64
	negID     int64
	maxSeqLen int64
}

var (
	_ InferenceBackend         = (*ORTBackend)(nil)
	_ BatchInferenceBackend    = (*ORTBackend)(nil)
	_ PromptPlanner            = (*ORTBackend)(nil)
	_ PreparedInferenceBackend = (*ORTBackend)(nil)
)

func newORTBackend(cfg Config) (InferenceBackend, error) {
	modelPath := strings.TrimSpace(cfg.ModelPath)
	if modelPath == "" {
		return nil, errors.New("laya: model_path is required for the onnx backend")
	}
	info, err := os.Stat(modelPath)
	if err != nil {
		return nil, fmt.Errorf("laya: stat model_path: %w", err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("laya: model_path %q is a directory, want an .onnx file", modelPath)
	}

	tokenizer, err := loadLocalTokenizer(cfg.TokenizerPath, modelPath)
	if err != nil {
		return nil, err
	}
	guardCfg, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return nil, err
	}

	releaseEnv, err := acquireORTEnvironment()
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = releaseEnv()
		}
	}()

	options, err := ort.NewSessionOptions()
	if err != nil {
		return nil, fmt.Errorf("laya: create onnx session options: %w", err)
	}
	defer func() { _ = options.Destroy() }()
	_ = options.SetGraphOptimizationLevel(ort.GraphOptimizationLevelEnableAll)
	_ = options.SetIntraOpNumThreads(1)
	_ = options.SetInterOpNumThreads(1)

	rawInputs, rawOutputs, err := ort.GetInputOutputInfoWithOptions(modelPath, options)
	if err != nil {
		return nil, fmt.Errorf("laya: inspect onnx model inputs/outputs: %w", err)
	}
	if len(rawInputs) == 0 {
		return nil, errors.New("laya: onnx model has no tensor inputs")
	}
	if len(rawOutputs) == 0 {
		return nil, errors.New("laya: onnx model has no tensor outputs")
	}
	inputSpecs := make([]ortInputSpec, 0, len(rawInputs))
	inputNames := make([]string, 0, len(rawInputs))
	for _, input := range rawInputs {
		if input.OrtValueType != ort.ONNXTypeTensor {
			return nil, fmt.Errorf("laya: onnx input %q is not a tensor (%s)", input.Name, input.OrtValueType)
		}
		role := classifyORTInputRole(input.Name)
		if role == "" {
			return nil, fmt.Errorf("laya: unsupported onnx input %q; expected input_ids, attention_mask, token_type_ids, position_ids, target_ids, or mask_positions", input.Name)
		}
		dtype := int(input.DataType)
		if dtype != int(ort.TensorElementDataTypeInt64) && dtype != int(ort.TensorElementDataTypeInt32) {
			return nil, fmt.Errorf("laya: onnx input %q dtype %s is not int64/int32", input.Name, input.DataType)
		}
		rank := len(input.Dimensions)
		switch role {
		case inputRoleInputIDs, inputRoleAttentionMask, inputRoleTokenTypes, inputRolePositionIDs:
			if rank != 2 {
				return nil, fmt.Errorf("laya: onnx input %q must be rank 2 [batch, seq], got %v", input.Name, input.Dimensions)
			}
		case inputRoleTargetIDs, inputRoleMaskPositions:
			if rank != 1 && rank != 2 {
				return nil, fmt.Errorf("laya: onnx input %q must be rank 1 or 2, got %v", input.Name, input.Dimensions)
			}
		}
		inputNames = append(inputNames, input.Name)
		inputSpecs = append(inputSpecs, ortInputSpec{
			name:  input.Name,
			role:  role,
			dtype: dtype,
			shape: append([]int64(nil), input.Dimensions...),
		})
	}

	chosenOutput, err := selectORTOutput(rawOutputs)
	if err != nil {
		return nil, err
	}
	if chosenOutput.OrtValueType != ort.ONNXTypeTensor {
		return nil, fmt.Errorf("laya: onnx output %q is not a tensor (%s)", chosenOutput.Name, chosenOutput.OrtValueType)
	}
	outputDType, ok := ortTensorDType(chosenOutput.DataType)
	if !ok {
		return nil, fmt.Errorf("laya: unsupported onnx output dtype %s for %q", chosenOutput.DataType, chosenOutput.Name)
	}
	if len(chosenOutput.Dimensions) != 2 && len(chosenOutput.Dimensions) != 3 {
		return nil, fmt.Errorf(
			"laya: onnx output %q must be compact [batch, targets] or [batch, 1, targets], or full [batch, seq, vocab], got %v",
			chosenOutput.Name, chosenOutput.Dimensions,
		)
	}
	outputInfo := tensorMetadata{
		Name:  chosenOutput.Name,
		Dims:  append([]int64(nil), chosenOutput.Dimensions...),
		DType: outputDType,
	}
	if err := validateORTModelProfile(outputInfo, guardCfg, tokenizer.VocabSize()); err != nil {
		return nil, err
	}

	session, err := ort.NewDynamicAdvancedSession(modelPath, inputNames, []string{outputInfo.Name}, options)
	if err != nil {
		return nil, fmt.Errorf("laya: load onnx model: %w", err)
	}

	clsID, sepID, maskID, err := tokenizer.SpecialTokenIDs()
	if err != nil {
		_ = session.Destroy()
		return nil, err
	}
	yesID, noID, err := tokenizer.VerbalizerIDs()
	if err != nil {
		_ = session.Destroy()
		return nil, err
	}

	backend := &ORTBackend{
		session:    session,
		inputNames: inputNames,
		inputInfos: inputSpecs,
		outputInfo: outputInfo,
		outputName: outputInfo.Name,
		tokenizer:  tokenizer,
		cfg:        guardCfg,
		runs:       newSerializedCancellableRunner(),
		releaseEnv: releaseEnv,

		vocab:     tokenizer.vocab,
		vocabSize: tokenizer.vocabSize,
		unkID:     tokenizer.unkID,
		clsID:     clsID,
		sepID:     sepID,
		maskID:    maskID,
		padID:     tokenizer.PadTokenID(),
		posID:     yesID,
		negID:     noID,
		maxSeqLen: int64(guardCfg.MaxInputTokens),
	}
	cleanup = false
	return backend, nil
}

func selectORTOutput(outputs []ort.InputOutputInfo) (ort.InputOutputInfo, error) {
	for _, output := range outputs {
		if strings.EqualFold(output.Name, "logits") {
			return output, nil
		}
	}
	for _, output := range outputs {
		if isCompactOutputName(output.Name) {
			return output, nil
		}
	}
	if len(outputs) == 0 {
		return ort.InputOutputInfo{}, errors.New("laya: onnx model has no outputs")
	}
	return outputs[0], nil
}

func ortTensorDType(dtype ort.TensorElementDataType) (tensorDType, bool) {
	switch int(dtype) {
	case int(ort.TensorElementDataTypeFloat):
		return tensorDTypeFloat32, true
	case int(ort.TensorElementDataTypeDouble):
		return tensorDTypeFloat64, true
	case int(ort.TensorElementDataTypeFloat16):
		return tensorDTypeFloat16, true
	case int(ort.TensorElementDataTypeBFloat16):
		return tensorDTypeBFloat16, true
	default:
		return "", false
	}
}

func ortElementDType(dtype tensorDType) (ort.TensorElementDataType, error) {
	switch dtype {
	case tensorDTypeFloat32:
		return ort.TensorElementDataTypeFloat, nil
	case tensorDTypeFloat64:
		return ort.TensorElementDataTypeDouble, nil
	case tensorDTypeFloat16:
		return ort.TensorElementDataTypeFloat16, nil
	case tensorDTypeBFloat16:
		return ort.TensorElementDataTypeBFloat16, nil
	default:
		return 0, fmt.Errorf("laya: unsupported onnx logits dtype %q", dtype)
	}
}

func (b *ORTBackend) promptTokenizer() promptTokenizer {
	if b.tokenizer != nil {
		return b.tokenizer
	}
	if len(b.vocab) == 0 {
		return nil
	}
	return &legacyORTTokenizer{
		vocab:     b.vocab,
		vocabSize: b.vocabSize,
		unkID:     b.unkID,
		clsID:     b.clsID,
		sepID:     b.sepID,
		maskID:    b.maskID,
		posID:     b.posID,
		negID:     b.negID,
	}
}

type legacyORTTokenizer struct {
	vocab     map[string]int64
	vocabSize int64
	unkID     int64
	clsID     int64
	sepID     int64
	maskID    int64
	posID     int64
	negID     int64
}

func (t *legacyORTTokenizer) VocabSize() int64 { return t.vocabSize }

func (t *legacyORTTokenizer) SpecialTokenIDs() (int64, int64, int64, error) {
	if t.clsID <= 0 || t.sepID <= 0 || t.maskID <= 0 {
		return 0, 0, 0, errors.New("laya: legacy tokenizer requires cls, sep, and mask IDs")
	}
	return t.clsID, t.sepID, t.maskID, nil
}

func (t *legacyORTTokenizer) VerbalizerIDs() (int64, int64, error) {
	return t.posID, t.negID, nil
}

func (t *legacyORTTokenizer) Encode(text string) ([]int64, error) {
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	var tokens []string
	var current []rune
	flush := func() {
		if len(current) == 0 {
			return
		}
		tokens = append(tokens, string(current))
		current = current[:0]
	}
	for _, r := range text {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_':
			if isCJK(r) {
				flush()
				tokens = append(tokens, string(r))
			} else {
				current = append(current, r)
			}
		default:
			flush()
			if !unicode.IsSpace(r) {
				tokens = append(tokens, string(r))
			}
		}
	}
	flush()
	ids := make([]int64, 0, len(tokens))
	for _, token := range tokens {
		if id, ok := t.vocab[token]; ok {
			ids = append(ids, id)
			continue
		}
		if id, ok := t.vocab[strings.ToLower(token)]; ok {
			ids = append(ids, id)
			continue
		}
		return nil, fmt.Errorf("laya: token %q is not in the configured vocabulary", token)
	}
	return ids, nil
}

func (b *ORTBackend) outputTensorMetadata() tensorMetadata {
	return tensorMetadata{
		Name:  b.outputInfo.Name,
		Dims:  append([]int64(nil), b.outputInfo.Dims...),
		DType: b.outputInfo.DType,
	}
}

func (b *ORTBackend) effectiveConfig() Config {
	cfg := b.cfg
	if cfg.MaxInputTokens == 0 {
		cfg.MaxInputTokens = int(b.maxSeqLen)
	}
	if cfg.MaxInputTokens == 0 {
		cfg.MaxInputTokens = defaultMaxInputTokens
	}
	return cfg
}

// PlanPrompts applies all prompt guards to the tokenizer's exact row IDs and
// verifies that the model output shape can stay within the memory bound.
func (b *ORTBackend) PlanPrompts(requests []InferenceRequest, cfg Config) (PreparedPromptBatch, error) {
	tokenizer := b.promptTokenizer()
	if tokenizer == nil {
		return PreparedPromptBatch{}, errors.New("laya: onnx backend has no tokenizer")
	}
	batch, err := planTokenPrompts(tokenizer, requests, cfg)
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	if len(batch.Rows) > 0 {
		targetCount := 0
		for _, row := range batch.Rows {
			if len(row.TargetIDs) > targetCount {
				targetCount = len(row.TargetIDs)
			}
		}
		if _, err := planLogitOutputLayout(
			b.outputTensorMetadata(),
			len(batch.Rows),
			batch.PromptTokens,
			targetCount,
			b.vocabSize,
		); err != nil {
			return PreparedPromptBatch{}, err
		}
	}
	return batch, nil
}

type ortSequence struct {
	ids       []int64
	maskPos   int
	targetIDs []int64
}

func (b *ORTBackend) buildBinarySequence(req InferenceRequest) ortSequence {
	if req.Kind == "" {
		req.Kind = plugin.JudgeKindNoul
	}
	limit := int(b.maxSeqLen)
	if limit <= 0 {
		limit = defaultMaxInputTokens
	}
	cfg := b.cfg
	cfg.MaxInputTokens = limit
	cfg.OnOverflow = overflowTruncate
	tokenizer := b.promptTokenizer()
	if tokenizer == nil {
		return ortSequence{}
	}
	plan, err := planTokenPrompts(tokenizer, []InferenceRequest{req}, cfg)
	if err != nil || len(plan.Rows) == 0 {
		return ortSequence{}
	}
	row := plan.Rows[0]
	return ortSequence{ids: row.IDs, maskPos: row.MaskPos, targetIDs: row.TargetIDs}
}

func (b *ORTBackend) InferPrepared(ctx context.Context, _ []InferenceRequest, batch PreparedPromptBatch) ([][]float64, error) {
	if len(batch.Rows) == 0 {
		return nil, errors.New("laya: prepared onnx prompt batch has no rows")
	}
	sequences := make([]ortSequence, len(batch.Rows))
	for index, row := range batch.Rows {
		sequences[index] = ortSequence{
			ids:       row.IDs,
			maskPos:   row.MaskPos,
			targetIDs: row.TargetIDs,
		}
	}
	return b.runSequences(ctx, sequences)
}

func (b *ORTBackend) runSequences(ctx context.Context, sequences []ortSequence) ([][]float64, error) {
	if len(sequences) == 0 {
		return nil, errors.New("laya: onnx batch is empty")
	}
	batchSize := len(sequences)
	seqLen := 0
	targetCount := 0
	for index, sequence := range sequences {
		if len(sequence.ids) == 0 {
			return nil, fmt.Errorf("laya: onnx sequence %d is empty", index)
		}
		if len(sequence.ids) > seqLen {
			seqLen = len(sequence.ids)
		}
		if index == 0 {
			targetCount = len(sequence.targetIDs)
		} else if len(sequence.targetIDs) != targetCount {
			return nil, fmt.Errorf("laya: onnx batch row %d has %d targets, want %d", index, len(sequence.targetIDs), targetCount)
		}
	}
	if seqLen == 0 || targetCount == 0 {
		return nil, errors.New("laya: onnx sequence or target set is empty")
	}

	layout, err := planLogitOutputLayout(
		b.outputTensorMetadata(),
		batchSize,
		seqLen,
		targetCount,
		b.vocabSize,
	)
	if err != nil {
		return nil, err
	}
	specs := make([]promptTargetSpec, batchSize)
	for index, sequence := range sequences {
		specs[index] = promptTargetSpec{MaskPos: sequence.maskPos, TargetIDs: sequence.targetIDs}
	}

	runner := b.runs
	if runner == nil {
		runner = newSerializedCancellableRunner()
	}
	var results [][]float64
	err = runner.Run(ctx, func() (cancellableRunControl, func() error, error) {
		if b.closed.Load() {
			return cancellableRunControl{}, nil, errors.New("laya: onnx backend is closed")
		}
		if b.session == nil {
			return cancellableRunControl{}, nil, errors.New("laya: onnx backend has no session")
		}
		inputValues, cleanupInputs, err := b.buildInputTensors(sequences, batchSize, seqLen)
		if err != nil {
			return cancellableRunControl{}, nil, err
		}
		outputValue, buffer, err := b.newLogitOutputValue(layout)
		if err != nil {
			cleanupInputs()
			return cancellableRunControl{}, nil, err
		}
		cleanupAll := func() {
			if outputValue != nil {
				_ = outputValue.Destroy()
				outputValue = nil
			}
			cleanupInputs()
		}
		runOptions, err := ort.NewRunOptions()
		if err != nil {
			cleanupAll()
			return cancellableRunControl{}, nil, fmt.Errorf("laya: create onnx run options: %w", err)
		}
		control := cancellableRunControl{
			terminate: runOptions.Terminate,
			cleanup: func() {
				_ = runOptions.Destroy()
				cleanupAll()
			},
		}
		run := func() error {
			if err := b.session.RunWithOptions(inputValues, []ort.Value{outputValue}, runOptions); err != nil {
				return fmt.Errorf("laya: onnx forward pass: %w", err)
			}
			if err := validateORTLogitOutput(outputValue, layout); err != nil {
				return err
			}
			extracted, err := extractTargetLogits(buffer, layout, specs)
			if err != nil {
				return err
			}
			results = extracted
			return nil
		}
		return control, run, nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

func (b *ORTBackend) buildInputTensors(sequences []ortSequence, batchSize, seqLen int) ([]ort.Value, func(), error) {
	inputIDs := make([]int64, batchSize*seqLen)
	attentionMask := make([]int64, batchSize*seqLen)
	tokenTypeIDs := make([]int64, batchSize*seqLen)
	positionIDs := make([]int64, batchSize*seqLen)
	padID := b.padID
	for batchIndex, sequence := range sequences {
		for position, id := range sequence.ids {
			offset := batchIndex*seqLen + position
			inputIDs[offset] = id
			attentionMask[offset] = 1
			positionIDs[offset] = int64(position)
		}
		for position := len(sequence.ids); position < seqLen; position++ {
			offset := batchIndex*seqLen + position
			inputIDs[offset] = padID
		}
	}
	targetCount := 0
	for _, sequence := range sequences {
		if len(sequence.targetIDs) > targetCount {
			targetCount = len(sequence.targetIDs)
		}
	}

	created := make([]ort.Value, 0, len(b.inputInfos))
	cleanup := func() {
		for _, value := range created {
			_ = value.Destroy()
		}
	}
	values := make([]ort.Value, 0, len(b.inputInfos))
	for _, spec := range b.inputInfos {
		var data []int64
		var shape []int64
		switch spec.role {
		case inputRoleInputIDs:
			data = inputIDs
			shape = []int64{int64(batchSize), int64(seqLen)}
		case inputRoleAttentionMask:
			data = attentionMask
			shape = []int64{int64(batchSize), int64(seqLen)}
		case inputRoleTokenTypes:
			data = tokenTypeIDs
			shape = []int64{int64(batchSize), int64(seqLen)}
		case inputRolePositionIDs:
			data = positionIDs
			shape = []int64{int64(batchSize), int64(seqLen)}
		case inputRoleTargetIDs:
			if len(spec.shape) == 1 {
				data = append([]int64(nil), sequences[0].targetIDs...)
				shape = []int64{int64(targetCount)}
				for _, sequence := range sequences[1:] {
					if !equalInt64Slices(sequence.targetIDs, sequences[0].targetIDs) {
						cleanup()
						return nil, nil, errors.New("laya: rank-1 target_ids input cannot represent differing row target IDs")
					}
				}
			} else {
				data = make([]int64, batchSize*targetCount)
				shape = []int64{int64(batchSize), int64(targetCount)}
				for batchIndex, sequence := range sequences {
					copy(data[batchIndex*targetCount:], sequence.targetIDs)
				}
			}
		case inputRoleMaskPositions:
			if len(spec.shape) == 1 {
				data = make([]int64, batchSize)
				shape = []int64{int64(batchSize)}
				for batchIndex, sequence := range sequences {
					data[batchIndex] = int64(sequence.maskPos)
				}
			} else {
				data = make([]int64, batchSize)
				shape = []int64{int64(batchSize), 1}
				for batchIndex, sequence := range sequences {
					data[batchIndex] = int64(sequence.maskPos)
				}
			}
		default:
			cleanup()
			return nil, nil, fmt.Errorf("laya: unsupported onnx input role %q", spec.role)
		}
		if err := validateTensorShape(spec.name, spec.shape, shape); err != nil {
			cleanup()
			return nil, nil, err
		}
		value, err := newORTIntTensor(shape, spec.dtype, data)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		values = append(values, value)
		created = append(created, value)
	}
	return values, cleanup, nil
}

func validateTensorShape(name string, expected, actual []int64) error {
	if len(expected) != len(actual) {
		return fmt.Errorf("laya: tensor %q rank %d does not match expected rank %d", name, len(actual), len(expected))
	}
	for index, dim := range expected {
		if dim > 0 && dim != actual[index] {
			return fmt.Errorf("laya: tensor %q dimension %d is %d, model requires %d", name, index, actual[index], dim)
		}
	}
	return nil
}

func newORTIntTensor(shape []int64, dtype int, data []int64) (ort.Value, error) {
	ortShape := ort.NewShape(shape...)
	switch dtype {
	case int(ort.TensorElementDataTypeInt64):
		tensor, err := ort.NewTensor(ortShape, data)
		if err != nil {
			return nil, fmt.Errorf("laya: create int64 onnx input tensor: %w", err)
		}
		return tensor, nil
	case int(ort.TensorElementDataTypeInt32):
		converted := make([]int32, len(data))
		for index, value := range data {
			if value < math.MinInt32 || value > math.MaxInt32 {
				return nil, fmt.Errorf("laya: input value %d cannot fit in int32", value)
			}
			converted[index] = int32(value)
		}
		tensor, err := ort.NewTensor(ortShape, converted)
		if err != nil {
			return nil, fmt.Errorf("laya: create int32 onnx input tensor: %w", err)
		}
		return tensor, nil
	default:
		return nil, fmt.Errorf("laya: unsupported onnx input dtype %d", dtype)
	}
}

func (b *ORTBackend) newLogitOutputValue(layout logitOutputLayout) (ort.Value, *logitBuffer, error) {
	buffer, err := allocateLogitBuffer(layout)
	if err != nil {
		return nil, nil, err
	}
	shape := ort.NewShape(layout.Shape...)
	var value ort.Value
	switch layout.DType {
	case tensorDTypeFloat32:
		value, err = ort.NewTensor(shape, buffer.f32)
	case tensorDTypeFloat64:
		value, err = ort.NewTensor(shape, buffer.f64)
	case tensorDTypeFloat16:
		value, err = ort.NewCustomDataTensor(shape, buffer.raw, ort.TensorElementDataTypeFloat16)
	case tensorDTypeBFloat16:
		value, err = ort.NewCustomDataTensor(shape, buffer.raw, ort.TensorElementDataTypeBFloat16)
	default:
		err = fmt.Errorf("laya: unsupported onnx logits dtype %q", layout.DType)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("laya: allocate onnx output tensor: %w", err)
	}
	return value, buffer, nil
}

func validateORTLogitOutput(value ort.Value, layout logitOutputLayout) error {
	if value == nil {
		return errors.New("laya: onnx forward pass returned no output")
	}
	shape := value.GetShape()
	if len(shape) != len(layout.Shape) {
		return fmt.Errorf("laya: onnx output rank %d does not match planned rank %d", len(shape), len(layout.Shape))
	}
	for index := range shape {
		if shape[index] != layout.Shape[index] {
			return fmt.Errorf("laya: onnx output shape %v does not match planned shape %v", shape, layout.Shape)
		}
	}
	expectedDType, err := ortElementDType(layout.DType)
	if err != nil {
		return err
	}
	if int(value.DataType()) != int(expectedDType) {
		return fmt.Errorf("laya: onnx output dtype %d does not match planned dtype %d", int(value.DataType()), int(expectedDType))
	}
	return nil
}

// Infer executes one ONNX Runtime forward pass through the same guarded planner.
func (b *ORTBackend) Infer(ctx context.Context, req InferenceRequest) ([]float64, error) {
	batch, err := b.PlanPrompts([]InferenceRequest{req}, b.effectiveConfig())
	if err != nil {
		return nil, err
	}
	results, err := b.InferPrepared(ctx, []InferenceRequest{req}, batch)
	if err != nil {
		return nil, err
	}
	switch req.Kind {
	case plugin.JudgeKindNoul:
		if len(results) != 1 || len(results[0]) != 2 {
			return nil, errors.New("laya: onnx binary forward pass returned unexpected results")
		}
		return results[0], nil
	case plugin.JudgeKindChoice, plugin.JudgeKindScore:
		odds := make([]float64, len(results))
		for index, row := range results {
			if len(row) != 2 {
				return nil, fmt.Errorf("laya: option row %d returned %d target logits, want [yes, no]", index, len(row))
			}
			odds[index] = row[0] - row[1]
		}
		return odds, nil
	default:
		return nil, fmt.Errorf("laya: onnx backend unsupported judge kind %q", req.Kind)
	}
}

// InferBatch executes one batched ONNX Runtime forward pass for up to 32
// independent noul questions.
func (b *ORTBackend) InferBatch(ctx context.Context, reqs []InferenceRequest) ([][]float64, error) {
	if len(reqs) > maxBatchQuestions {
		return nil, fmt.Errorf("laya: %d questions exceed max batch of %d parallel noul questions", len(reqs), maxBatchQuestions)
	}
	if len(reqs) == 0 {
		return [][]float64{}, nil
	}
	for index, req := range reqs {
		if req.Kind != plugin.JudgeKindNoul {
			return nil, fmt.Errorf("laya: onnx batch row %d has kind %q, want noul", index, req.Kind)
		}
	}
	batch, err := b.PlanPrompts(reqs, b.effectiveConfig())
	if err != nil {
		return nil, err
	}
	return b.InferPrepared(ctx, reqs, batch)
}

// Close destroys the ONNX Runtime session and releases the shared environment.
func (b *ORTBackend) Close() error {
	runner := b.runs
	if runner == nil {
		runner = newSerializedCancellableRunner()
	}
	return runner.Run(context.Background(), func() (cancellableRunControl, func() error, error) {
		return cancellableRunControl{}, func() error {
			if !b.closed.CompareAndSwap(false, true) {
				return nil
			}
			var errs []error
			if b.session != nil {
				if err := b.session.Destroy(); err != nil {
					errs = append(errs, err)
				}
				b.session = nil
			}
			if b.releaseEnv != nil {
				if err := b.releaseEnv(); err != nil {
					errs = append(errs, err)
				}
				b.releaseEnv = nil
			}
			return errors.Join(errs...)
		}, nil
	})
}
