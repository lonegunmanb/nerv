package nibprovider

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	// TaskGoEval is the first-class Go sandbox evaluation task type.
	TaskGoEval = "nib_go_eval"
	// TaskRustEval is the first-class Rust sandbox evaluation task type.
	TaskRustEval = "nib_rust_eval"

	// EvalLangGo identifies Go code evaluation specs.
	EvalLangGo = "go"
	// EvalLangRust identifies Rust code evaluation specs.
	EvalLangRust = "rust"

	// DefaultEvalTargetTriple is used when target_triple is omitted.
	DefaultEvalTargetTriple = "linux/amd64"
	// DefaultRustEvalProfile is the default Rust compilation profile.
	DefaultRustEvalProfile = "dev"

	maxCodeEvalBytes = 256 * 1024
)

// CodeEvalSpec is the normalized, provider-owned representation of a sandboxed
// Go or Rust evaluation task. It deliberately contains no nib types.
type CodeEvalSpec struct {
	Lang             string         `json:"lang,omitempty"`
	Code             string         `json:"code"`
	GoMod            string         `json:"go_mod,omitempty"`
	GoSum            string         `json:"go_sum,omitempty"`
	CargoToml        string         `json:"cargo_toml,omitempty"`
	CargoLock        string         `json:"cargo_lock,omitempty"`
	ToolchainVersion string         `json:"toolchain_version"`
	TargetTriple     string         `json:"target_triple,omitempty"`
	Profile          string         `json:"profile,omitempty"`
	Input            map[string]any `json:"input,omitempty"`
}

// ParseCodeEvalSpec derives the language from taskType, decodes the payload,
// and enforces the code-evaluation validation rules.
func ParseCodeEvalSpec(taskType string, payloadJSON []byte) (CodeEvalSpec, error) {
	lang, err := codeEvalLangForTaskType(taskType)
	if err != nil {
		return CodeEvalSpec{}, err
	}
	if len(bytes.TrimSpace(payloadJSON)) == 0 {
		return CodeEvalSpec{}, errors.New("nib: code evaluation payload must not be empty")
	}
	var spec CodeEvalSpec
	if err := json.Unmarshal(payloadJSON, &spec); err != nil {
		return CodeEvalSpec{}, fmt.Errorf("nib: decode code evaluation payload: %w", err)
	}
	if explicit := strings.TrimSpace(spec.Lang); explicit == "" {
		spec.Lang = lang
	} else if !strings.EqualFold(explicit, lang) {
		return CodeEvalSpec{}, fmt.Errorf("nib: task %q requires lang %q, got %q", taskType, lang, explicit)
	} else {
		spec.Lang = lang
	}
	if err := normalizeCodeEvalSpec(&spec); err != nil {
		return CodeEvalSpec{}, err
	}
	return spec, nil
}

// ComputeBuildCacheKey returns the deterministic build cache key for spec.
// Code, manifest, and lockfile content are normalized to LF before hashing.
func ComputeBuildCacheKey(spec CodeEvalSpec) (string, error) {
	if err := normalizeCodeEvalSpec(&spec); err != nil {
		return "", err
	}
	manifest := spec.GoMod
	lock := spec.GoSum
	if spec.Lang == EvalLangRust {
		manifest = spec.CargoToml
		lock = spec.CargoLock
	}
	material := struct {
		Lang             string `json:"lang"`
		CodeSHA256       string `json:"code_sha256"`
		ManifestSHA256   string `json:"manifest_sha256"`
		LockSHA256       string `json:"lock_sha256"`
		TargetTriple     string `json:"target_triple"`
		ToolchainVersion string `json:"toolchain_version"`
		Profile          string `json:"profile"`
	}{
		Lang:             spec.Lang,
		CodeSHA256:       sha256EvalComponent(spec.Code),
		ManifestSHA256:   sha256EvalComponent(manifest),
		LockSHA256:       sha256EvalComponent(lock),
		TargetTriple:     spec.TargetTriple,
		ToolchainVersion: spec.ToolchainVersion,
		Profile:          spec.Profile,
	}
	canonical, err := json.Marshal(material)
	if err != nil {
		return "", fmt.Errorf("nib: canonicalize code evaluation cache key: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return "eval-" + hex.EncodeToString(sum[:]), nil
}

func codeEvalLangForTaskType(taskType string) (string, error) {
	switch strings.TrimSpace(taskType) {
	case TaskGoEval:
		return EvalLangGo, nil
	case TaskRustEval:
		return EvalLangRust, nil
	default:
		return "", fmt.Errorf("nib: unsupported code evaluation task type %q", taskType)
	}
}

func normalizeCodeEvalSpec(spec *CodeEvalSpec) error {
	spec.Lang = strings.ToLower(strings.TrimSpace(spec.Lang))
	switch spec.Lang {
	case EvalLangGo, EvalLangRust:
	default:
		return fmt.Errorf("nib: code evaluation lang must be %q or %q, got %q", EvalLangGo, EvalLangRust, spec.Lang)
	}
	if strings.TrimSpace(spec.Code) == "" {
		return errors.New("nib: code evaluation code must not be empty")
	}
	if len(spec.Code) > maxCodeEvalBytes {
		return fmt.Errorf("nib: code evaluation code exceeds %d bytes", maxCodeEvalBytes)
	}
	spec.ToolchainVersion = strings.TrimSpace(spec.ToolchainVersion)
	if spec.ToolchainVersion == "" {
		return errors.New("nib: code evaluation toolchain_version must not be empty")
	}
	if strings.Contains(strings.ToLower(spec.ToolchainVersion), "latest") || strings.Contains(spec.ToolchainVersion, "*") {
		return fmt.Errorf("nib: code evaluation toolchain_version %q must be pinned", spec.ToolchainVersion)
	}
	spec.TargetTriple = strings.TrimSpace(spec.TargetTriple)
	if spec.TargetTriple == "" {
		spec.TargetTriple = DefaultEvalTargetTriple
	}
	switch spec.Lang {
	case EvalLangGo:
		if spec.CargoToml != "" || spec.CargoLock != "" {
			return errors.New("nib: go evaluation must not declare cargo_toml or cargo_lock")
		}
		spec.Profile = ""
	case EvalLangRust:
		if spec.GoMod != "" || spec.GoSum != "" {
			return errors.New("nib: rust evaluation must not declare go_mod or go_sum")
		}
		spec.Profile = strings.ToLower(strings.TrimSpace(spec.Profile))
		if spec.Profile == "" {
			spec.Profile = DefaultRustEvalProfile
		}
		if spec.Profile != "dev" && spec.Profile != "release" {
			return fmt.Errorf("nib: rust evaluation profile must be %q or %q, got %q", "dev", "release", spec.Profile)
		}
	}
	return nil
}

func sha256EvalComponent(value string) string {
	sum := sha256.Sum256([]byte(normalizeEvalLF(value)))
	return hex.EncodeToString(sum[:])
}

func normalizeEvalLF(value string) string {
	value = strings.ReplaceAll(value, "\r\n", "\n")
	return strings.ReplaceAll(value, "\r", "\n")
}

func goEvalTaskSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:       plugin.KindTask,
		Provider:   ProviderName,
		TypeName:   TaskGoEval,
		Execution:  plugin.ExecutionComplexOffload,
		MaxTimeout: spi.MaxTaskTimeout,
		Attributes: map[string]plugin.AttrSchema{
			"code":              {Name: "code", Type: cty.String, Required: true},
			"toolchain_version": {Name: "toolchain_version", Type: cty.String, Required: true},
			"go_mod":            {Name: "go_mod", Type: cty.String},
			"go_sum":            {Name: "go_sum", Type: cty.String},
			"target_triple":     {Name: "target_triple", Type: cty.String},
			"input":             {Name: "input", Type: cty.DynamicPseudoType},
		},
		Outputs: map[string]cty.Type{"result": cty.DynamicPseudoType},
	}
}

func rustEvalTaskSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:       plugin.KindTask,
		Provider:   ProviderName,
		TypeName:   TaskRustEval,
		Execution:  plugin.ExecutionComplexOffload,
		MaxTimeout: spi.MaxTaskTimeout,
		Attributes: map[string]plugin.AttrSchema{
			"code":              {Name: "code", Type: cty.String, Required: true},
			"toolchain_version": {Name: "toolchain_version", Type: cty.String, Required: true},
			"cargo_toml":        {Name: "cargo_toml", Type: cty.String},
			"cargo_lock":        {Name: "cargo_lock", Type: cty.String},
			"profile":           {Name: "profile", Type: cty.String},
			"target_triple":     {Name: "target_triple", Type: cty.String},
			"input":             {Name: "input", Type: cty.DynamicPseudoType},
		},
		Outputs: map[string]cty.Type{"result": cty.DynamicPseudoType},
	}
}
