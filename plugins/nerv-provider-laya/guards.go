package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"golang.org/x/text/unicode/norm"
)

const (
	defaultMaxInputTokens  = 512
	hardMaxInputTokens     = 1024
	defaultMaxOptionTokens = 48
	hardMaxOptionTokens    = 48
	defaultMaxOptions      = 8
	hardMaxOptions         = 16
	maxBatchQuestions      = 32
	defaultTemperature     = 1.0

	backendONNX    = "onnx"
	backendFixture = "fixture"

	overflowTruncate = "truncate"
	overflowReject   = "reject"

	framingTokenOverhead = 4
	tieTolerance         = 1e-12
)

var defaultScoreScale = []string{"1", "2", "3", "4", "5"}

// TokenCounter reports the token count of a text segment.
type TokenCounter func(text string) int

// PreparedSequence is the guarded input sequence handed to an inference backend.
type PreparedSequence struct {
	Text         string
	Options      []string
	PromptTokens int
	Truncated    bool
}

// GuardError marks a runtime hard-limit rejection that must be returned as a
// valid JudgeOutcomeError envelope rather than a transport failure.
type GuardError struct {
	Message string
}

func (e *GuardError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func normalizeConfig(cfg Config) (Config, error) {
	cfg.Model = strings.TrimSpace(cfg.Model)
	if cfg.Model == "" {
		return Config{}, errors.New("laya: model is required")
	}
	if isFloatingModelAlias(cfg.Model) {
		return Config{}, fmt.Errorf("laya: model %q must pin an exact snapshot version ([NERV001])", cfg.Model)
	}

	cfg.Backend = strings.ToLower(strings.TrimSpace(cfg.Backend))
	if cfg.Backend == "" {
		cfg.Backend = backendONNX
	}
	if cfg.Backend != backendONNX && cfg.Backend != backendFixture {
		return Config{}, fmt.Errorf("laya: unsupported backend %q", cfg.Backend)
	}

	var err error
	if cfg.MaxInputTokens, err = normalizeLimit("max_input_tokens", cfg.MaxInputTokens, defaultMaxInputTokens, hardMaxInputTokens); err != nil {
		return Config{}, err
	}
	if cfg.MaxOptionTokens, err = normalizeLimit("max_option_tokens", cfg.MaxOptionTokens, defaultMaxOptionTokens, hardMaxOptionTokens); err != nil {
		return Config{}, err
	}
	if cfg.MaxOptions, err = normalizeLimit("max_options", cfg.MaxOptions, defaultMaxOptions, hardMaxOptions); err != nil {
		return Config{}, err
	}

	cfg.OnOverflow = strings.ToLower(strings.TrimSpace(cfg.OnOverflow))
	if cfg.OnOverflow == "" {
		cfg.OnOverflow = overflowTruncate
	}
	if cfg.OnOverflow != overflowTruncate && cfg.OnOverflow != overflowReject {
		return Config{}, fmt.Errorf("laya: unsupported on_overflow %q (want %q or %q)", cfg.OnOverflow, overflowTruncate, overflowReject)
	}

	if cfg.Temperature != nil {
		if err := validateTemperature(*cfg.Temperature); err != nil {
			return Config{}, err
		}
	}

	if len(cfg.DefaultScoreScale) == 0 {
		cfg.DefaultScoreScale = cloneStrings(defaultScoreScale)
	} else {
		cfg.DefaultScoreScale = cloneStrings(cfg.DefaultScoreScale)
		if err := validateLabels("default_score_scale", cfg.DefaultScoreScale); err != nil {
			return Config{}, err
		}
		if len(cfg.DefaultScoreScale) > hardMaxOptions {
			return Config{}, fmt.Errorf("laya: default_score_scale has %d entries, exceeding hard limit %d", len(cfg.DefaultScoreScale), hardMaxOptions)
		}
	}
	return cfg, nil
}

func normalizeLimit(name string, value, defaultValue, hardMax int) (int, error) {
	if value == 0 {
		return defaultValue, nil
	}
	if value < 0 {
		return 0, fmt.Errorf("laya: %s %d must be positive", name, value)
	}
	if value > hardMax {
		return 0, fmt.Errorf("laya: %s %d exceeds hard limit %d", name, value, hardMax)
	}
	return value, nil
}

func isFloatingModelAlias(model string) bool {
	normalized := strings.ToLower(strings.TrimSpace(model))
	if normalized == "" {
		return false
	}
	if normalized == "latest" || strings.Contains(normalized, "*") {
		return true
	}
	for _, suffix := range []string{"-latest", "@latest", ":latest", "-nightly", "-canary", "-preview"} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

func validateTemperature(temperature float64) error {
	if math.IsNaN(temperature) || math.IsInf(temperature, 0) || temperature <= 0 {
		return fmt.Errorf("laya: temperature %v must be finite and > 0", temperature)
	}
	return nil
}

func effectiveTemperature(cfg Config) float64 {
	if cfg.Temperature == nil {
		return defaultTemperature
	}
	return *cfg.Temperature
}

func runeTokenCounter(text string) int {
	return utf8.RuneCountInString(text)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

type guardRow struct {
	Body     string
	Criteria string
	Suffix   string
}

type guardedRow struct {
	Body      string
	Tokens    int
	Truncated bool
}

// guardRows applies the exact token budget to each composed row:
// four framing IDs + body + criteria + question/option. Fixed criteria and
// suffix content is never shortened; only the UTF-8 body may be truncated.
// The returned PromptTokens follows the batch convention and is the longest
// guarded row, i.e. the sequence width submitted to the model.
func guardRows(rows []guardRow, cfg Config, counter TokenCounter) ([]guardedRow, int, bool, error) {
	if counter == nil {
		counter = runeTokenCounter
	}
	normalized, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return nil, 0, false, err
	}
	cfg = normalized

	guarded := make([]guardedRow, len(rows))
	maxTokens := 0
	anyTruncated := false
	for index, row := range rows {
		fixed := row.Criteria + row.Suffix
		fixedTokens, countErr := countTokens(counter, fixed)
		if countErr != nil {
			return nil, 0, false, countErr
		}
		fixedTokens += framingTokenOverhead
		if fixedTokens > cfg.MaxInputTokens {
			return nil, 0, false, &GuardError{Message: fmt.Sprintf(
				"laya: fixed prompt content for row %d requires %d tokens, exceeding max_input_tokens=%d",
				index, fixedTokens, cfg.MaxInputTokens,
			)}
		}
		rowTokens := func(body string) (int, error) {
			tokens, countErr := countTokens(counter, body+fixed)
			if countErr != nil {
				return 0, countErr
			}
			return tokens + framingTokenOverhead, nil
		}
		total, countErr := rowTokens(row.Body)
		if countErr != nil {
			return nil, 0, false, countErr
		}
		if total <= cfg.MaxInputTokens {
			guarded[index] = guardedRow{Body: row.Body, Tokens: total}
			if total > maxTokens {
				maxTokens = total
			}
			continue
		}
		if cfg.OnOverflow == overflowReject {
			return nil, 0, false, &GuardError{Message: fmt.Sprintf(
				"laya: prompt row %d has %d tokens, exceeding max_input_tokens=%d",
				index, total, cfg.MaxInputTokens,
			)}
		}

		runes := []rune(row.Body)
		low, high := 0, len(runes)
		for low < high {
			mid := (low + high + 1) / 2
			tokens, midErr := rowTokens(string(runes[:mid]))
			if midErr != nil {
				return nil, 0, false, midErr
			}
			if tokens <= cfg.MaxInputTokens {
				low = mid
			} else {
				high = mid - 1
			}
		}
		// Tokenizers may be non-monotonic at merge boundaries. Probe forward
		// from the binary-search result so an extension that still fits is not
		// discarded.
		for low < len(runes) {
			tokens, probeErr := rowTokens(string(runes[:low+1]))
			if probeErr != nil {
				return nil, 0, false, probeErr
			}
			if tokens > cfg.MaxInputTokens {
				break
			}
			low++
		}
		truncated := string(runes[:low])
		promptTokens, countErr := rowTokens(truncated)
		if countErr != nil {
			return nil, 0, false, countErr
		}
		if promptTokens > cfg.MaxInputTokens {
			return nil, 0, false, &GuardError{Message: fmt.Sprintf(
				"laya: unable to truncate prompt row %d within max_input_tokens=%d",
				index, cfg.MaxInputTokens,
			)}
		}
		guarded[index] = guardedRow{Body: truncated, Tokens: promptTokens, Truncated: true}
		anyTruncated = true
		if promptTokens > maxTokens {
			maxTokens = promptTokens
		}
	}
	return guarded, maxTokens, anyTruncated, nil
}

func validateOptionGuard(options []string, cfg Config, counter TokenCounter) error {
	if counter == nil {
		counter = runeTokenCounter
	}
	if len(options) > cfg.MaxOptions {
		return &GuardError{Message: fmt.Sprintf(
			"laya: %d options exceed max_options=%d; split into coarse-then-fine two-level judge",
			len(options), cfg.MaxOptions,
		)}
	}
	for index, option := range options {
		tokens, err := countTokens(counter, option)
		if err != nil {
			return err
		}
		if tokens > cfg.MaxOptionTokens {
			return &GuardError{Message: fmt.Sprintf(
				"laya: option %d has %d tokens, exceeding max_option_tokens=%d",
				index, tokens, cfg.MaxOptionTokens,
			)}
		}
	}
	return nil
}

// PrepareSequence enforces the option cardinality, option token, and input
// token guards. Overflow handling never silently drops trailing text. When
// options are present, the returned body is the longest UTF-8 prefix that
// keeps every option row within budget.
func PrepareSequence(text string, options []string, cfg Config, counter TokenCounter) (PreparedSequence, error) {
	if counter == nil {
		counter = runeTokenCounter
	}
	normalized, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return PreparedSequence{}, err
	}
	cfg = normalized
	if err := validateOptionGuard(options, cfg, counter); err != nil {
		return PreparedSequence{}, err
	}

	rows := make([]guardRow, 0, maxInt(1, len(options)))
	if len(options) == 0 {
		rows = append(rows, guardRow{Body: text})
	} else {
		for _, option := range options {
			rows = append(rows, guardRow{Body: text, Suffix: option})
		}
	}
	guarded, promptTokens, truncated, err := guardRows(rows, cfg, counter)
	if err != nil {
		return PreparedSequence{}, err
	}
	body := guarded[0].Body
	for _, row := range guarded[1:] {
		if len([]rune(row.Body)) < len([]rune(body)) {
			body = row.Body
		}
	}
	return PreparedSequence{
		Text:         body,
		Options:      cloneStrings(options),
		PromptTokens: promptTokens,
		Truncated:    truncated,
	}, nil
}

func normalizeConfigForGuards(cfg Config) (Config, error) {
	if cfg.MaxInputTokens == 0 {
		cfg.MaxInputTokens = defaultMaxInputTokens
	}
	if cfg.MaxOptionTokens == 0 {
		cfg.MaxOptionTokens = defaultMaxOptionTokens
	}
	if cfg.MaxOptions == 0 {
		cfg.MaxOptions = defaultMaxOptions
	}
	if cfg.OnOverflow == "" {
		cfg.OnOverflow = overflowTruncate
	}
	if cfg.MaxInputTokens < 0 || cfg.MaxInputTokens > hardMaxInputTokens {
		return Config{}, fmt.Errorf("laya: max_input_tokens %d is outside [1, %d]", cfg.MaxInputTokens, hardMaxInputTokens)
	}
	if cfg.MaxOptionTokens < 0 || cfg.MaxOptionTokens > hardMaxOptionTokens {
		return Config{}, fmt.Errorf("laya: max_option_tokens %d is outside [1, %d]", cfg.MaxOptionTokens, hardMaxOptionTokens)
	}
	if cfg.MaxOptions < 0 || cfg.MaxOptions > hardMaxOptions {
		return Config{}, fmt.Errorf("laya: max_options %d is outside [1, %d]", cfg.MaxOptions, hardMaxOptions)
	}
	if cfg.OnOverflow != overflowTruncate && cfg.OnOverflow != overflowReject {
		return Config{}, fmt.Errorf("laya: unsupported on_overflow %q", cfg.OnOverflow)
	}
	return cfg, nil
}

func countTokens(counter TokenCounter, text string) (int, error) {
	tokens := counter(text)
	if tokens < 0 {
		return 0, &GuardError{Message: "laya: token counter returned a negative count"}
	}
	return tokens, nil
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	out := make([]string, len(values))
	copy(out, values)
	return out
}

// CalibrateBinary calibrates binary [MASK] logits with temperature scaling.
func CalibrateBinary(logitPos, logitNeg, temperature float64) (float64, error) {
	if err := validateTemperature(temperature); err != nil {
		return 0, err
	}
	if err := validateFinite("logit_pos", logitPos); err != nil {
		return 0, err
	}
	if err := validateFinite("logit_neg", logitNeg); err != nil {
		return 0, err
	}
	maxLogit := math.Max(logitPos, logitNeg)
	expPos, err := scaledExp(logitPos, maxLogit, temperature)
	if err != nil {
		return 0, err
	}
	expNeg, err := scaledExp(logitNeg, maxLogit, temperature)
	if err != nil {
		return 0, err
	}
	denominator := expPos + expNeg
	if denominator <= 0 || math.IsNaN(denominator) || math.IsInf(denominator, 0) {
		return 0, errors.New("laya: binary calibration denominator is not finite")
	}
	probability := expPos / denominator
	if math.IsNaN(probability) || math.IsInf(probability, 0) || probability < 0 || probability > 1 {
		return 0, fmt.Errorf("laya: binary probability %v must be finite and within [0, 1]", probability)
	}
	return probability, nil
}

// CalibrateChoice converts choice logits into a normalized class distribution
// with deterministic sorted-key argmax tie-breaking.
func CalibrateChoice(labels []string, logits []float64, temperature float64) (plugin.ClassAnswer, error) {
	probabilities, err := calibrateDistribution(labels, logits, temperature)
	if err != nil {
		return plugin.ClassAnswer{}, err
	}
	distribution := make(map[string]float64, len(labels))
	for index, label := range labels {
		distribution[label] = probabilities[index]
	}
	return plugin.ClassAnswer{
		Distribution: distribution,
		TopLabel:     deterministicArgmax(distribution),
	}, nil
}

// CalibrateScore converts ordinal scale logits into a ScoreAnswer with an
// expected value and max-probability confidence.
func CalibrateScore(scale []string, logits []float64, temperature float64) (plugin.ScoreAnswer, error) {
	probabilities, err := calibrateDistribution(scale, logits, temperature)
	if err != nil {
		return plugin.ScoreAnswer{}, err
	}
	distribution := make(map[string]float64, len(scale))
	confidence := 0.0
	expected := 0.0
	for index, label := range scale {
		probability := probabilities[index]
		distribution[label] = probability
		if probability > confidence {
			confidence = probability
		}
		value := float64(index + 1)
		if parsed, parseErr := strconv.ParseFloat(strings.TrimSpace(label), 64); parseErr == nil &&
			!math.IsNaN(parsed) && !math.IsInf(parsed, 0) {
			value = parsed
		}
		expected += probability * value
	}
	if math.IsNaN(expected) || math.IsInf(expected, 0) {
		return plugin.ScoreAnswer{}, fmt.Errorf("laya: score value %v must be finite", expected)
	}
	if math.IsNaN(confidence) || math.IsInf(confidence, 0) || confidence < 0 || confidence > 1 {
		return plugin.ScoreAnswer{}, fmt.Errorf("laya: score confidence %v must be finite and within [0, 1]", confidence)
	}
	return plugin.ScoreAnswer{
		Kind:         plugin.ScoreKindOrdinal,
		Value:        expected,
		Confidence:   confidence,
		Distribution: distribution,
	}, nil
}

func calibrateDistribution(labels []string, logits []float64, temperature float64) ([]float64, error) {
	if err := validateTemperature(temperature); err != nil {
		return nil, err
	}
	if len(labels) == 0 {
		return nil, errors.New("laya: labels must not be empty")
	}
	if len(labels) != len(logits) {
		return nil, fmt.Errorf("laya: %d labels do not match %d logits", len(labels), len(logits))
	}
	if err := validateLabels("labels", labels); err != nil {
		return nil, err
	}
	maxLogit := logits[0]
	for index, logit := range logits {
		if err := validateFinite(fmt.Sprintf("logit[%d]", index), logit); err != nil {
			return nil, err
		}
		if logit > maxLogit {
			maxLogit = logit
		}
	}
	exponentials := make([]float64, len(logits))
	denominator := 0.0
	for index, logit := range logits {
		value, err := scaledExp(logit, maxLogit, temperature)
		if err != nil {
			return nil, err
		}
		exponentials[index] = value
		denominator += value
	}
	if denominator <= 0 || math.IsNaN(denominator) || math.IsInf(denominator, 0) {
		return nil, errors.New("laya: softmax denominator is not finite")
	}
	probabilities := make([]float64, len(exponentials))
	for index, value := range exponentials {
		probability := value / denominator
		if math.IsNaN(probability) || math.IsInf(probability, 0) || probability < 0 || probability > 1 {
			return nil, fmt.Errorf("laya: probability[%d] %v must be finite and within [0, 1]", index, probability)
		}
		probabilities[index] = probability
	}
	adjustDistributionSum(probabilities)
	sum := 0.0
	for _, probability := range probabilities {
		sum += probability
	}
	if math.Abs(sum-1.0) > 1e-6 {
		return nil, fmt.Errorf("laya: probability distribution sum %v is outside [1-1e-6, 1+1e-6]", sum)
	}
	return probabilities, nil
}

func adjustDistributionSum(probabilities []float64) {
	if len(probabilities) == 0 {
		return
	}
	maxIndex := 0
	for index := 1; index < len(probabilities); index++ {
		if probabilities[index] > probabilities[maxIndex] {
			maxIndex = index
		}
	}
	for range 3 {
		sum := 0.0
		for _, probability := range probabilities {
			sum += probability
		}
		diff := 1.0 - sum
		if diff == 0 {
			return
		}
		candidate := probabilities[maxIndex] + diff
		if candidate < 0 || candidate > 1 {
			return
		}
		probabilities[maxIndex] = candidate
	}
}

func scaledExp(value, maxValue, temperature float64) (float64, error) {
	diff := (value - maxValue) / temperature
	if math.IsNaN(diff) {
		return 0, errors.New("laya: scaled logit is NaN")
	}
	if math.IsInf(diff, -1) {
		return 0, nil
	}
	if math.IsInf(diff, 1) {
		return 0, errors.New("laya: scaled logit overflowed")
	}
	return math.Exp(diff), nil
}

func validateFinite(name string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("laya: %s %v must be finite", name, value)
	}
	return nil
}

func validateLabels(name string, labels []string) error {
	seen := make(map[string]struct{}, len(labels))
	for index, label := range labels {
		if strings.TrimSpace(label) == "" {
			return fmt.Errorf("laya: %s[%d] must not be blank", name, index)
		}
		if _, duplicate := seen[label]; duplicate {
			return fmt.Errorf("laya: %s contains duplicate label %q", name, label)
		}
		seen[label] = struct{}{}
	}
	return nil
}

func deterministicArgmax(distribution map[string]float64) string {
	labels := make([]string, 0, len(distribution))
	for label := range distribution {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	if len(labels) == 0 {
		return ""
	}
	maximum := distribution[labels[0]]
	for _, label := range labels[1:] {
		if value := distribution[label]; value > maximum {
			maximum = value
		}
	}
	for _, label := range labels {
		if maximum-distribution[label] <= tieTolerance {
			return label
		}
	}
	return labels[0]
}

// promptTokenizer is the tokenizer contract used by token-aware prompt
// planning. Implementations must derive every special and verbalizer ID from
// the selected tokenizer snapshot rather than substituting hash IDs.
type promptTokenizer interface {
	Encode(text string) ([]int64, error)
	SpecialTokenIDs() (clsID, sepID, maskID int64, err error)
	VerbalizerIDs() (yesID, noID int64, err error)
	VocabSize() int64
}

type hfTokenizerFile struct {
	AddedTokens   []hfAddedToken         `json:"added_tokens"`
	Normalizer    *hfNormalizerConfig    `json:"normalizer"`
	PreTokenizer  *hfPreTokenizerConfig  `json:"pre_tokenizer"`
	PostProcessor *hfPostProcessorConfig `json:"post_processor"`
	Model         hfModelConfig          `json:"model"`
}

type hfAddedToken struct {
	ID         int64  `json:"id"`
	Content    string `json:"content"`
	Special    bool   `json:"special"`
	SingleWord bool   `json:"single_word"`
	LStrip     bool   `json:"lstrip"`
	RStrip     bool   `json:"rstrip"`
	Normalized *bool  `json:"normalized"`
}

type hfPostProcessorConfig struct {
	Type          string                         `json:"type"`
	SpecialTokens map[string]hfSpecialTokenEntry `json:"special_tokens"`
}

type hfSpecialTokenEntry struct {
	IDs []int64 `json:"ids"`
}

type hfTokenizerConfig struct {
	BosToken  json.RawMessage `json:"bos_token"`
	EosToken  json.RawMessage `json:"eos_token"`
	ClsToken  json.RawMessage `json:"cls_token"`
	SepToken  json.RawMessage `json:"sep_token"`
	MaskToken json.RawMessage `json:"mask_token"`
	UnkToken  json.RawMessage `json:"unk_token"`
	PadToken  json.RawMessage `json:"pad_token"`
}

type hfPattern struct {
	String string `json:"String"`
	Regex  string `json:"Regex"`
}

type hfNormalizerConfig struct {
	Type              string               `json:"type"`
	Normalizers       []hfNormalizerConfig `json:"normalizers"`
	Prepend           string               `json:"prepend"`
	Pattern           hfPattern            `json:"pattern"`
	Content           string               `json:"content"`
	StripLeft         *bool                `json:"strip_left"`
	StripRight        *bool                `json:"strip_right"`
	CleanText         *bool                `json:"clean_text"`
	HandleChineseChar *bool                `json:"handle_chinese_chars"`
	StripAccents      *bool                `json:"strip_accents"`
	Lowercase         *bool                `json:"lowercase"`
}

type hfPreTokenizerConfig struct {
	Type           string                 `json:"type"`
	Pretokenizers  []hfPreTokenizerConfig `json:"pretokenizers"`
	AddPrefixSpace *bool                  `json:"add_prefix_space"`
	Replacement    string                 `json:"replacement"`
	PrependsScheme string                 `json:"prepend_scheme"`
	Behavior       string                 `json:"behavior"`
	UseRegex       *bool                  `json:"use_regex"`
	Split          *bool                  `json:"split"`
	Pattern        hfPattern              `json:"pattern"`
}

type hfModelConfig struct {
	Type                    string            `json:"type"`
	Vocab                   json.RawMessage   `json:"vocab"`
	Merges                  []json.RawMessage `json:"merges"`
	UnkToken                json.RawMessage   `json:"unk_token"`
	UnkID                   *int64            `json:"unk_id"`
	ContinuingSubwordPrefix string            `json:"continuing_subword_prefix"`
	MaxInputCharsPerWord    *int              `json:"max_input_chars_per_word"`
	ByteFallback            bool              `json:"byte_fallback"`
}

type addedTokenEntry struct {
	content           string
	normalizedContent string
	normalized        bool
	singleWord        bool
	lstrip            bool
	rstrip            bool
	id                int64
}

type localTokenizer struct {
	path              string
	modelType         string
	vocab             map[string]int64
	idToToken         map[int64]string
	vocabSize         int64
	merges            []string
	mergeRanks        map[string]int
	unigramScores     map[string]float64
	unigramMaxRunes   int
	unigramMinScore   float64
	wordPiecePrefix   string
	wordPieceMaxChars int
	byteFallback      bool
	unkID             int64
	clsID             int64
	sepID             int64
	maskID            int64
	padID             int64
	yesID             int64
	noID              int64
	addedTokens       []addedTokenEntry
	addedByContent    map[string]int64
	normalizer        *hfNormalizerConfig
	preTokenizer      *hfPreTokenizerConfig
	postProcessor     *hfPostProcessorConfig
	tokenizerConfig   *hfTokenizerConfig
}

func discoverTokenizerFile(modelPath string) string {
	modelPath = strings.TrimSpace(modelPath)
	if modelPath == "" {
		return ""
	}
	clean := filepath.Clean(modelPath)
	dir := filepath.Dir(clean)
	candidates := []string{
		filepath.Join(dir, "tokenizer.json"),
		filepath.Join(dir, "tokenizer", "tokenizer.json"),
		filepath.Join(filepath.Dir(dir), "tokenizer.json"),
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if _, duplicate := seen[candidate]; duplicate {
			continue
		}
		seen[candidate] = struct{}{}
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() {
			return candidate
		}
	}
	return ""
}

func loadLocalTokenizer(tokenizerPath, modelPath string) (*localTokenizer, error) {
	trimmed := strings.TrimSpace(tokenizerPath)
	if trimmed == "" {
		trimmed = discoverTokenizerFile(modelPath)
		if trimmed == "" {
			return nil, fmt.Errorf("laya: tokenizer_path is required (no tokenizer.json found beside model %q)", modelPath)
		}
	}
	raw, err := os.ReadFile(trimmed)
	if err != nil {
		return nil, fmt.Errorf("laya: read tokenizer_path: %w", err)
	}
	var parsed hfTokenizerFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("laya: decode tokenizer.json: %w", err)
	}
	if strings.TrimSpace(parsed.Model.Type) == "" {
		return nil, errors.New("laya: tokenizer.json is missing model.type")
	}
	tokenizer := &localTokenizer{
		path:            trimmed,
		modelType:       strings.ToLower(strings.TrimSpace(parsed.Model.Type)),
		vocab:           make(map[string]int64),
		idToToken:       make(map[int64]string),
		mergeRanks:      make(map[string]int),
		unigramScores:   make(map[string]float64),
		unkID:           -1,
		clsID:           -1,
		sepID:           -1,
		maskID:          -1,
		padID:           -1,
		yesID:           -1,
		noID:            -1,
		addedByContent:  make(map[string]int64),
		normalizer:      parsed.Normalizer,
		preTokenizer:    parsed.PreTokenizer,
		postProcessor:   parsed.PostProcessor,
		byteFallback:    parsed.Model.ByteFallback,
		wordPiecePrefix: "##",
	}
	tokenizerConfig, err := loadTokenizerConfig(trimmed)
	if err != nil {
		return nil, err
	}
	tokenizer.tokenizerConfig = tokenizerConfig
	if err := tokenizer.loadModelVocabulary(parsed.Model); err != nil {
		return nil, err
	}
	for _, added := range parsed.AddedTokens {
		if added.Content == "" {
			continue
		}
		if added.ID < 0 {
			return nil, fmt.Errorf("laya: tokenizer added token %q has negative ID %d", added.Content, added.ID)
		}
		normalized := !added.Special
		if added.Normalized != nil {
			normalized = *added.Normalized
		}
		normalizedContent := added.Content
		if normalized {
			matchContent, normalizeErr := normalizeHF(added.Content, tokenizer.normalizer)
			if normalizeErr != nil {
				return nil, fmt.Errorf("laya: normalize added token %q: %w", added.Content, normalizeErr)
			}
			normalizedContent = matchContent
		}
		entry := addedTokenEntry{
			content:           added.Content,
			normalizedContent: normalizedContent,
			normalized:        normalized,
			singleWord:        added.SingleWord,
			lstrip:            added.LStrip,
			rstrip:            added.RStrip,
			id:                added.ID,
		}
		tokenizer.addedTokens = append(tokenizer.addedTokens, entry)
		tokenizer.addedByContent[added.Content] = added.ID
		tokenizer.vocab[added.Content] = added.ID
		tokenizer.idToToken[added.ID] = added.Content
	}
	sort.SliceStable(tokenizer.addedTokens, func(i, j int) bool {
		return len(tokenizer.addedTokens[i].normalizedContent) > len(tokenizer.addedTokens[j].normalizedContent)
	})
	if len(tokenizer.vocab) == 0 {
		return nil, errors.New("laya: tokenizer.json contains an empty vocabulary")
	}
	var maxID int64 = -1
	for token, id := range tokenizer.vocab {
		if id < 0 {
			return nil, fmt.Errorf("laya: tokenizer token %q has negative ID %d", token, id)
		}
		if id > maxID {
			maxID = id
		}
		tokenizer.idToToken[id] = token
	}
	tokenizer.vocabSize = maxID + 1
	if tokenizer.vocabSize <= 0 {
		return nil, errors.New("laya: tokenizer vocabulary is empty")
	}
	if err := tokenizer.resolveSpecialTokens(parsed.Model); err != nil {
		return nil, err
	}
	if err := tokenizer.resolveVerbalizers(); err != nil {
		return nil, err
	}
	return tokenizer, nil
}

func loadTokenizerConfig(tokenizerPath string) (*hfTokenizerConfig, error) {
	dir := filepath.Dir(tokenizerPath)
	candidates := []string{
		filepath.Join(dir, "tokenizer_config.json"),
		filepath.Join(filepath.Dir(dir), "tokenizer_config.json"),
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if _, duplicate := seen[candidate]; duplicate {
			continue
		}
		seen[candidate] = struct{}{}
		raw, err := os.ReadFile(candidate)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("laya: read tokenizer_config.json: %w", err)
		}
		var parsed hfTokenizerConfig
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return nil, fmt.Errorf("laya: decode tokenizer_config.json: %w", err)
		}
		return &parsed, nil
	}
	return nil, nil
}

func (t *localTokenizer) loadModelVocabulary(model hfModelConfig) error {
	if len(model.Vocab) == 0 || string(model.Vocab) == "null" {
		return errors.New("laya: tokenizer.json model.vocab is required")
	}
	var object map[string]int64
	if err := json.Unmarshal(model.Vocab, &object); err == nil {
		for token, id := range object {
			t.vocab[token] = id
		}
	} else {
		var entries [][]json.RawMessage
		if arrayErr := json.Unmarshal(model.Vocab, &entries); arrayErr != nil {
			return fmt.Errorf("laya: tokenizer.json model.vocab must be an object or unigram array: %w", err)
		}
		for index, entry := range entries {
			if len(entry) == 0 {
				return fmt.Errorf("laya: tokenizer.json unigram vocab entry %d is empty", index)
			}
			var token string
			if unmarshalErr := json.Unmarshal(entry[0], &token); unmarshalErr != nil {
				return fmt.Errorf("laya: tokenizer.json unigram vocab entry %d token: %w", index, unmarshalErr)
			}
			id := int64(index)
			t.vocab[token] = id
			if len(entry) > 1 {
				var score float64
				if unmarshalErr := json.Unmarshal(entry[1], &score); unmarshalErr == nil {
					t.unigramScores[token] = score
				}
			}
		}
	}

	switch t.modelType {
	case "bpe":
		for index, rawMerge := range model.Merges {
			var text string
			if err := json.Unmarshal(rawMerge, &text); err == nil {
				parts := strings.Split(text, " ")
				if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
					return fmt.Errorf("laya: tokenizer.json merge %d %q must contain two tokens", index, text)
				}
				t.merges = append(t.merges, text)
				t.mergeRanks[parts[0]+"\x00"+parts[1]] = index
				continue
			}
			var pair []string
			if err := json.Unmarshal(rawMerge, &pair); err != nil || len(pair) != 2 {
				return fmt.Errorf("laya: tokenizer.json merge %d must be a string pair or two-element array", index)
			}
			t.merges = append(t.merges, pair[0]+" "+pair[1])
			t.mergeRanks[pair[0]+"\x00"+pair[1]] = index
		}
	case "wordpiece":
		if strings.TrimSpace(model.ContinuingSubwordPrefix) != "" {
			t.wordPiecePrefix = model.ContinuingSubwordPrefix
		}
		t.wordPieceMaxChars = 100
		if model.MaxInputCharsPerWord != nil && *model.MaxInputCharsPerWord > 0 {
			t.wordPieceMaxChars = *model.MaxInputCharsPerWord
		}
	case "unigram":
		t.unigramMaxRunes = 1
		t.unigramMinScore = math.Inf(1)
		for token, score := range t.unigramScores {
			if runes := utf8.RuneCountInString(token); runes > t.unigramMaxRunes {
				t.unigramMaxRunes = runes
			}
			if score < t.unigramMinScore {
				t.unigramMinScore = score
			}
		}
		if math.IsInf(t.unigramMinScore, 1) {
			t.unigramMinScore = 0
		}
		for token := range t.vocab {
			if runes := utf8.RuneCountInString(token); runes > t.unigramMaxRunes {
				t.unigramMaxRunes = runes
			}
		}
	default:
		return fmt.Errorf("laya: unsupported tokenizer.json model.type %q (want bpe, wordpiece, or unigram)", t.modelType)
	}
	return nil
}

func (t *localTokenizer) resolveSpecialTokens(model hfModelConfig) error {
	if model.UnkID != nil && *model.UnkID >= 0 {
		t.unkID = *model.UnkID
	} else if token := tokenFromRaw(model.UnkToken); token != "" {
		t.unkID = tokenizerLookup(t.vocab, token)
	}
	if t.unkID < 0 && t.tokenizerConfig != nil {
		t.unkID = tokenizerLookup(t.vocab, tokenFromRaw(t.tokenizerConfig.UnkToken))
	}
	if t.unkID < 0 {
		t.unkID = t.resolveRoleToken("[UNK]", "<unk>", "<UNK>", "<|unknown|>")
	}
	clsAliases := []string{"[CLS]", "<cls>", "<CLS>", "<bos>", "<s>", "<|startoftext|>", "<|begin_of_text|>"}
	sepAliases := []string{"[SEP]", "<sep>", "<SEP>", "<eos>", "</s>", "<|endoftext|>", "<|end_of_text|>"}
	maskAliases := []string{"[MASK]", "<mask>", "<MASK>", "[mask]", "<|mask|>", "<mask_token>"}
	t.clsID = t.resolveConfiguredRole(nil, t.configToken("cls_token"), clsAliases...)
	if t.clsID < 0 {
		t.clsID = t.resolveConfiguredRole(nil, t.configToken("bos_token"), clsAliases...)
	}
	t.sepID = t.resolveConfiguredRole(nil, t.configToken("sep_token"), sepAliases...)
	if t.sepID < 0 {
		t.sepID = t.resolveConfiguredRole(nil, t.configToken("eos_token"), sepAliases...)
	}
	t.maskID = t.resolveConfiguredRole(nil, t.configToken("mask_token"), maskAliases...)
	t.padID = t.resolveConfiguredRole(nil, t.configToken("pad_token"), "[PAD]", "<pad>", "<|padding|>", "[pad]", "<|endoftext|>")
	var missing []string
	if t.clsID < 0 {
		missing = append(missing, "CLS (<s>/[CLS]/<cls>)")
	}
	if t.sepID < 0 {
		missing = append(missing, "SEP (</s>/[SEP]/<sep>)")
	}
	if t.maskID < 0 {
		missing = append(missing, "MASK (<mask>/[MASK])")
	}
	if len(missing) > 0 {
		return fmt.Errorf("laya: tokenizer %q is missing required special token(s): %s", t.path, strings.Join(missing, ", "))
	}
	return nil
}

func (t *localTokenizer) configToken(name string) string {
	if t.tokenizerConfig == nil {
		return ""
	}
	switch name {
	case "bos_token":
		return tokenFromRaw(t.tokenizerConfig.BosToken)
	case "eos_token":
		return tokenFromRaw(t.tokenizerConfig.EosToken)
	case "cls_token":
		return tokenFromRaw(t.tokenizerConfig.ClsToken)
	case "sep_token":
		return tokenFromRaw(t.tokenizerConfig.SepToken)
	case "mask_token":
		return tokenFromRaw(t.tokenizerConfig.MaskToken)
	case "unk_token":
		return tokenFromRaw(t.tokenizerConfig.UnkToken)
	case "pad_token":
		return tokenFromRaw(t.tokenizerConfig.PadToken)
	default:
		return ""
	}
}

func (t *localTokenizer) resolveConfiguredRole(_ json.RawMessage, configured string, aliases ...string) int64 {
	if configured != "" {
		if id := tokenizerLookup(t.vocab, configured); id >= 0 {
			return id
		}
	}
	return t.resolveRoleToken(aliases...)
}

func (t *localTokenizer) resolveRoleToken(aliases ...string) int64 {
	for _, alias := range aliases {
		if id, ok := t.addedByContent[alias]; ok && id >= 0 {
			return id
		}
	}
	if t.postProcessor != nil {
		for _, alias := range aliases {
			if entry, ok := t.postProcessor.SpecialTokens[alias]; ok && len(entry.IDs) > 0 && entry.IDs[0] >= 0 {
				return entry.IDs[0]
			}
		}
	}
	return firstTokenizerToken(t.vocab, aliases...)
}

func (t *localTokenizer) resolveVerbalizers() error {
	yes, err := t.encodeWordForVerbalizer("yes")
	if err != nil {
		return err
	}
	no, err := t.encodeWordForVerbalizer("no")
	if err != nil {
		return err
	}
	t.yesID = yes
	t.noID = no
	return nil
}

func (t *localTokenizer) encodeWordForVerbalizer(word string) (int64, error) {
	ids, err := t.Encode(word)
	if err != nil {
		return 0, err
	}
	if len(ids) != 1 {
		return 0, fmt.Errorf("laya: tokenizer %q must encode %q as a single token, got %d IDs", t.path, word, len(ids))
	}
	return ids[0], nil
}

func tokenFromRaw(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text
	}
	var object struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(raw, &object); err == nil {
		return object.Content
	}
	return ""
}

func tokenizerLookup(vocab map[string]int64, token string) int64 {
	if id, ok := vocab[token]; ok {
		return id
	}
	return -1
}

func firstTokenizerToken(vocab map[string]int64, aliases ...string) int64 {
	for _, alias := range aliases {
		if id := tokenizerLookup(vocab, alias); id >= 0 {
			return id
		}
	}
	return -1
}

func (t *localTokenizer) VocabSize() int64 { return t.vocabSize }

func (t *localTokenizer) SpecialTokenIDs() (int64, int64, int64, error) {
	if t.clsID < 0 || t.sepID < 0 || t.maskID < 0 {
		return 0, 0, 0, fmt.Errorf("laya: tokenizer %q is missing special token IDs", t.path)
	}
	return t.clsID, t.sepID, t.maskID, nil
}

func (t *localTokenizer) VerbalizerIDs() (int64, int64, error) {
	if t.yesID < 0 || t.noID < 0 {
		return 0, 0, fmt.Errorf("laya: tokenizer %q is missing single-token yes/no verbalizers", t.path)
	}
	return t.yesID, t.noID, nil
}

func (t *localTokenizer) PadTokenID() int64 {
	if t.padID >= 0 {
		return t.padID
	}
	return 0
}

type tokenSegment struct {
	text string
	id   int64
}

func (t *localTokenizer) Encode(text string) ([]int64, error) {
	if text == "" {
		return nil, nil
	}
	var ids []int64
	atStart := true
	for _, segment := range t.splitAddedTokens(text, false) {
		if segment.id >= 0 {
			ids = append(ids, segment.id)
			atStart = false
			continue
		}
		normalized, err := normalizeHF(segment.text, t.normalizer)
		if err != nil {
			return nil, err
		}
		if normalized == "" {
			atStart = false
			continue
		}
		for _, sub := range t.splitAddedTokens(normalized, true) {
			if sub.id >= 0 {
				ids = append(ids, sub.id)
				atStart = false
				continue
			}
			pieces, err := pretokenizeHF(sub.text, t.preTokenizer, atStart)
			if err != nil {
				return nil, err
			}
			atStart = false
			for _, piece := range pieces {
				pieceIDs, err := t.encodeModelPiece(piece)
				if err != nil {
					return nil, err
				}
				ids = append(ids, pieceIDs...)
			}
		}
	}
	return ids, nil
}

func (t *localTokenizer) splitAddedTokens(text string, normalized bool) []tokenSegment {
	if text == "" {
		return nil
	}
	candidates := make([]addedTokenEntry, 0, len(t.addedTokens))
	for _, added := range t.addedTokens {
		if added.normalized == normalized && added.normalizedContent != "" {
			candidates = append(candidates, added)
		}
	}
	if len(candidates) == 0 {
		return []tokenSegment{{text: text, id: -1}}
	}
	var segments []tokenSegment
	startOffset := 0
	for index := 0; index < len(text); {
		matchPos := -1
		var match addedTokenEntry
		for pos := index; pos < len(text); {
			var longest *addedTokenEntry
			for candidateIndex := range candidates {
				candidate := &candidates[candidateIndex]
				if strings.HasPrefix(text[pos:], candidate.normalizedContent) {
					longest = candidate
					break
				}
			}
			if longest != nil && (!longest.singleWord || tokenizerSingleWordMatch(text, pos, len(longest.normalizedContent))) {
				matchPos = pos
				match = *longest
				break
			}
			_, size := utf8.DecodeRuneInString(text[pos:])
			if size <= 0 {
				size = 1
			}
			pos += size
		}
		if matchPos < 0 {
			break
		}
		start := matchPos
		stop := matchPos + len(match.normalizedContent)
		if match.lstrip {
			if trimmedStart := tokenizerTrailingSpaceStart(text[:start]); trimmedStart > startOffset {
				start = trimmedStart
			} else {
				start = startOffset
			}
		}
		if start < startOffset {
			start = startOffset
		}
		if match.rstrip {
			stop += tokenizerLeadingSpaceBytes(text[stop:])
		}
		if startOffset < start {
			segments = append(segments, tokenSegment{text: text[startOffset:start], id: -1})
		}
		segments = append(segments, tokenSegment{id: match.id})
		startOffset = stop
		index = stop
	}
	if startOffset < len(text) {
		segments = append(segments, tokenSegment{text: text[startOffset:], id: -1})
	}
	return segments
}

func tokenizerSingleWordMatch(text string, start, length int) bool {
	if start > 0 {
		previous, _ := utf8.DecodeLastRuneInString(text[:start])
		if isTokenizerWordRune(previous) {
			return false
		}
	}
	end := start + length
	if end < len(text) {
		next, _ := utf8.DecodeRuneInString(text[end:])
		if isTokenizerWordRune(next) {
			return false
		}
	}
	return true
}

func isTokenizerWordRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsMark(r)
}

func tokenizerTrailingSpaceStart(text string) int {
	end := len(text)
	for end > 0 {
		r, size := utf8.DecodeLastRuneInString(text[:end])
		if !unicode.IsSpace(r) {
			break
		}
		end -= size
	}
	return end
}

func tokenizerLeadingSpaceBytes(text string) int {
	pos := 0
	for pos < len(text) {
		r, size := utf8.DecodeRuneInString(text[pos:])
		if !unicode.IsSpace(r) {
			break
		}
		pos += size
	}
	return pos
}

func (t *localTokenizer) encodeModelPiece(piece string) ([]int64, error) {
	if piece == "" {
		return nil, nil
	}
	switch t.modelType {
	case "bpe":
		return t.encodeBPEPiece(piece)
	case "wordpiece":
		return t.encodeWordPiecePiece(piece)
	case "unigram":
		return t.encodeUnigramPiece(piece)
	default:
		return nil, fmt.Errorf("laya: unsupported tokenizer model %q", t.modelType)
	}
}

func (t *localTokenizer) encodeBPEPiece(piece string) ([]int64, error) {
	symbols := make([]string, 0, utf8.RuneCountInString(piece))
	for _, r := range piece {
		symbols = append(symbols, string(r))
	}
	for len(symbols) > 1 {
		bestRank := int(^uint(0) >> 1)
		bestIndex := -1
		for index := 0; index+1 < len(symbols); index++ {
			rank, ok := t.mergeRanks[symbols[index]+"\x00"+symbols[index+1]]
			if ok && rank < bestRank {
				bestRank = rank
				bestIndex = index
			}
		}
		if bestIndex < 0 {
			break
		}
		left := symbols[bestIndex]
		right := symbols[bestIndex+1]
		merged := make([]string, 0, len(symbols)-1)
		for index := 0; index < len(symbols); {
			if index+1 < len(symbols) && symbols[index] == left && symbols[index+1] == right {
				merged = append(merged, left+right)
				index += 2
				continue
			}
			merged = append(merged, symbols[index])
			index++
		}
		symbols = merged
	}
	ids := make([]int64, 0, len(symbols))
	for _, symbol := range symbols {
		if id, ok := t.vocab[symbol]; ok {
			ids = append(ids, id)
			continue
		}
		if t.byteFallback {
			for _, value := range []byte(symbol) {
				fallback := fmt.Sprintf("<0x%02X>", value)
				if id, ok := t.vocab[fallback]; ok {
					ids = append(ids, id)
					continue
				}
				if t.unkID >= 0 {
					ids = append(ids, t.unkID)
					continue
				}
				return nil, fmt.Errorf("laya: token %q has no byte fallback token and tokenizer has no unk token", symbol)
			}
			continue
		}
		if t.unkID >= 0 {
			ids = append(ids, t.unkID)
			continue
		}
		return nil, fmt.Errorf("laya: token %q is not in tokenizer vocabulary and tokenizer has no unk token", symbol)
	}
	return ids, nil
}

func (t *localTokenizer) encodeWordPiecePiece(piece string) ([]int64, error) {
	var ids []int64
	var current []rune
	flush := func() error {
		if len(current) == 0 {
			return nil
		}
		segmented, err := t.wordpieceSegment(string(current))
		if err != nil {
			return err
		}
		ids = append(ids, segmented...)
		current = current[:0]
		return nil
	}
	for _, r := range piece {
		if isCJK(r) {
			if err := flush(); err != nil {
				return nil, err
			}
			segmented, err := t.wordpieceSegment(string(r))
			if err != nil {
				return nil, err
			}
			ids = append(ids, segmented...)
			continue
		}
		current = append(current, r)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return ids, nil
}

func (t *localTokenizer) wordpieceSegment(word string) ([]int64, error) {
	runes := []rune(word)
	if len(runes) == 0 {
		return nil, nil
	}
	if t.wordPieceMaxChars > 0 && len(runes) > t.wordPieceMaxChars {
		if t.unkID >= 0 {
			return []int64{t.unkID}, nil
		}
		return nil, fmt.Errorf("laya: word %q exceeds max_input_chars_per_word=%d and tokenizer has no unk token", word, t.wordPieceMaxChars)
	}
	if id, ok := t.vocab[word]; ok {
		return []int64{id}, nil
	}
	var ids []int64
	start := 0
	for start < len(runes) {
		end := len(runes)
		found := int64(-1)
		for start < end {
			candidate := string(runes[start:end])
			if start > 0 {
				candidate = t.wordPiecePrefix + candidate
			}
			if id, ok := t.vocab[candidate]; ok {
				found = id
				break
			}
			end--
		}
		if found < 0 {
			if t.unkID >= 0 {
				return []int64{t.unkID}, nil
			}
			return nil, fmt.Errorf("laya: wordpiece %q could not be segmented and tokenizer has no unk token", word)
		}
		ids = append(ids, found)
		start = end
	}
	return ids, nil
}

func (t *localTokenizer) encodeUnigramPiece(piece string) ([]int64, error) {
	runes := []rune(piece)
	count := len(runes)
	if count == 0 {
		return nil, nil
	}
	type node struct {
		score float64
		prev  int
		id    int64
	}
	best := make([]node, count+1)
	for index := 1; index <= count; index++ {
		best[index].score = math.Inf(-1)
		best[index].prev = -1
	}
	for start := 0; start < count; start++ {
		if math.IsInf(best[start].score, -1) {
			continue
		}
		maxLength := t.unigramMaxRunes
		if maxLength < 1 {
			maxLength = 1
		}
		if maxLength > count-start {
			maxLength = count - start
		}
		for length := 1; length <= maxLength; length++ {
			substring := string(runes[start : start+length])
			id, ok := t.vocab[substring]
			if !ok {
				continue
			}
			score := t.unigramScores[substring]
			candidate := best[start].score + score
			if candidate > best[start+length].score {
				best[start+length] = node{score: candidate, prev: start, id: id}
			}
		}
		if t.unkID >= 0 {
			candidate := best[start].score + t.unigramMinScore - 10
			if candidate > best[start+1].score {
				best[start+1] = node{score: candidate, prev: start, id: t.unkID}
			}
		}
	}
	if math.IsInf(best[count].score, -1) || best[count].prev < 0 {
		if t.unkID >= 0 {
			return nil, fmt.Errorf("laya: tokenizer could not encode %q", piece)
		}
		return nil, fmt.Errorf("laya: tokenizer could not encode %q and has no unk token", piece)
	}
	reversed := make([]int64, 0, count)
	for position := count; position > 0; position = best[position].prev {
		reversed = append(reversed, best[position].id)
	}
	ids := make([]int64, len(reversed))
	for index := range reversed {
		ids[len(reversed)-1-index] = reversed[index]
	}
	return ids, nil
}

func normalizeHF(text string, cfg *hfNormalizerConfig) (string, error) {
	if cfg == nil || strings.TrimSpace(cfg.Type) == "" {
		return text, nil
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Type)) {
	case "identity":
		return text, nil
	case "lowercase":
		return strings.ToLower(text), nil
	case "nfc":
		return norm.NFC.String(text), nil
	case "nfd":
		return norm.NFD.String(text), nil
	case "nfkc":
		return norm.NFKC.String(text), nil
	case "nfkd":
		return norm.NFKD.String(text), nil
	case "sequence":
		current := text
		for index := range cfg.Normalizers {
			normalized, err := normalizeHF(current, &cfg.Normalizers[index])
			if err != nil {
				return "", err
			}
			current = normalized
		}
		return current, nil
	case "prepend":
		return cfg.Prepend + text, nil
	case "replace":
		if cfg.Pattern.String != "" {
			return strings.ReplaceAll(text, cfg.Pattern.String, cfg.Content), nil
		}
		if cfg.Pattern.Regex != "" {
			compiled, err := regexp.Compile(cfg.Pattern.Regex)
			if err != nil {
				return "", fmt.Errorf("laya: tokenizer normalizer replace regex: %w", err)
			}
			return compiled.ReplaceAllString(text, cfg.Content), nil
		}
		return text, nil
	case "strip":
		if cfg.StripLeft == nil || *cfg.StripLeft {
			text = strings.TrimLeftFunc(text, unicode.IsSpace)
		}
		if cfg.StripRight == nil || *cfg.StripRight {
			text = strings.TrimRightFunc(text, unicode.IsSpace)
		}
		return text, nil
	case "bertnormalizer":
		return normalizeBert(text, cfg), nil
	default:
		return "", fmt.Errorf("laya: unsupported tokenizer normalizer %q", cfg.Type)
	}
}

func normalizeBert(text string, cfg *hfNormalizerConfig) string {
	clean := cfg.CleanText == nil || *cfg.CleanText
	handleChinese := cfg.HandleChineseChar == nil || *cfg.HandleChineseChar
	lowercase := cfg.Lowercase != nil && *cfg.Lowercase
	stripAccents := lowercase
	if cfg.StripAccents != nil {
		stripAccents = *cfg.StripAccents
	}
	var builder strings.Builder
	for _, r := range text {
		if clean {
			if r == 0 || r == 0xFFFD || unicode.IsControl(r) {
				if r == '\t' || r == '\n' || r == '\r' {
					builder.WriteRune(' ')
				}
				continue
			}
			if unicode.IsSpace(r) {
				builder.WriteRune(' ')
				continue
			}
		}
		if handleChinese && isCJK(r) {
			builder.WriteRune(' ')
			builder.WriteRune(r)
			builder.WriteRune(' ')
			continue
		}
		builder.WriteRune(r)
	}
	result := builder.String()
	if lowercase {
		result = strings.ToLower(result)
	}
	if stripAccents {
		result = strings.Map(func(r rune) rune {
			if unicode.Is(unicode.Mn, r) {
				return -1
			}
			return r
		}, norm.NFD.String(result))
	}
	return result
}

var byteLevelPattern = regexp.MustCompile(`'s|'t|'re|'ve|'m|'ll|'d| ?\p{L}+| ?\p{N}+| ?[^\s\p{L}\p{N}]+|\s+`)

var byteToUnicode, unicodeToByte = buildByteLevelMaps()

func buildByteLevelMaps() (map[byte]rune, map[rune]byte) {
	allowed := func(value int) bool {
		return (value >= 33 && value <= 126) || (value >= 161 && value <= 172) || (value >= 174 && value <= 255)
	}
	bytesList := make([]rune, 0, 256)
	charsList := make([]rune, 0, 256)
	for value := 0; value < 256; value++ {
		if allowed(value) {
			bytesList = append(bytesList, rune(value))
			charsList = append(charsList, rune(value))
		}
	}
	offset := 0
	for value := 0; value < 256; value++ {
		if allowed(value) {
			continue
		}
		bytesList = append(bytesList, rune(value))
		charsList = append(charsList, rune(256+offset))
		offset++
	}
	byteMap := make(map[byte]rune, 256)
	runeMap := make(map[rune]byte, 256)
	for index := range bytesList {
		byteMap[byte(bytesList[index])] = charsList[index]
		runeMap[charsList[index]] = byte(bytesList[index])
	}
	return byteMap, runeMap
}

func byteLevelEncode(text string) string {
	var builder strings.Builder
	builder.Grow(len(text) * 2)
	for index := 0; index < len(text); index++ {
		builder.WriteRune(byteToUnicode[text[index]])
	}
	return builder.String()
}

func pretokenizeHF(text string, cfg *hfPreTokenizerConfig, atStart bool) ([]string, error) {
	if text == "" {
		return nil, nil
	}
	if cfg == nil || strings.TrimSpace(cfg.Type) == "" {
		return []string{text}, nil
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Type)) {
	case "sequence":
		pieces := []string{text}
		for index := range cfg.Pretokenizers {
			var next []string
			for pieceIndex, piece := range pieces {
				subPieces, err := pretokenizeHF(piece, &cfg.Pretokenizers[index], atStart && pieceIndex == 0)
				if err != nil {
					return nil, err
				}
				next = append(next, subPieces...)
			}
			pieces = next
		}
		return pieces, nil
	case "bytelevel":
		current := text
		addPrefixSpace := cfg.AddPrefixSpace == nil || *cfg.AddPrefixSpace
		if addPrefixSpace && !strings.HasPrefix(current, " ") {
			current = " " + current
		}
		var matches []string
		if cfg.UseRegex == nil || *cfg.UseRegex {
			matches = byteLevelPattern.FindAllString(current, -1)
		} else {
			matches = []string{current}
		}
		if len(matches) == 0 {
			matches = []string{current}
		}
		pieces := make([]string, len(matches))
		for index, match := range matches {
			pieces[index] = byteLevelEncode(match)
		}
		return pieces, nil
	case "bertpretokenizer":
		return bertPreTokenize(text), nil
	case "whitespace":
		re := regexp.MustCompile(`[\p{L}\p{N}_]+|[^\s\p{L}\p{N}_]+`)
		return re.FindAllString(text, -1), nil
	case "whitespacesplit":
		return strings.Fields(text), nil
	case "metaspace":
		replacement := cfg.Replacement
		if replacement == "" {
			replacement = "▁"
		}
		prependScheme := strings.ToLower(strings.TrimSpace(cfg.PrependsScheme))
		if prependScheme == "" {
			if cfg.AddPrefixSpace != nil && !*cfg.AddPrefixSpace {
				prependScheme = "never"
			} else {
				prependScheme = "always"
			}
		}
		current := strings.ReplaceAll(text, " ", replacement)
		if !strings.HasPrefix(current, replacement) && (prependScheme == "always" || (prependScheme == "first" && atStart)) {
			current = replacement + current
		}
		if cfg.Split != nil && !*cfg.Split {
			return []string{current}, nil
		}
		parts := strings.Split(current, replacement)
		pieces := make([]string, 0, len(parts))
		for index, part := range parts {
			if part == "" {
				continue
			}
			prefix := ""
			if index > 0 || strings.HasPrefix(current, replacement) {
				prefix = replacement
			}
			pieces = append(pieces, prefix+part)
		}
		return pieces, nil
	case "split":
		if cfg.Pattern.String != "" {
			return strings.Split(text, cfg.Pattern.String), nil
		}
		if cfg.Pattern.Regex != "" {
			compiled, err := regexp.Compile(cfg.Pattern.Regex)
			if err != nil {
				return nil, fmt.Errorf("laya: tokenizer pre_tokenizer split regex: %w", err)
			}
			return compiled.Split(text, -1), nil
		}
		return []string{text}, nil
	default:
		return nil, fmt.Errorf("laya: unsupported tokenizer pre_tokenizer %q", cfg.Type)
	}
}

func bertPreTokenize(text string) []string {
	var pieces []string
	var current []rune
	flush := func() {
		if len(current) == 0 {
			return
		}
		pieces = append(pieces, string(current))
		current = current[:0]
	}
	for _, r := range text {
		switch {
		case unicode.IsSpace(r):
			flush()
		case unicode.IsPunct(r):
			flush()
			pieces = append(pieces, string(r))
		default:
			current = append(current, r)
		}
	}
	flush()
	return pieces
}
