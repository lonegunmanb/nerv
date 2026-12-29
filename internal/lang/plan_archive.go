package lang

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ErrPlanCorrupted signals an invalid or modified plan archive.
var ErrPlanCorrupted = errors.New("lang: compiled plan corrupted or tampered")

// ComputePlanRevision computes the canonical SHA-256 revision of a plan.
func ComputePlanRevision(plan *CompiledPlan) (string, error) {
	if plan == nil {
		return "", errors.New("lang: cannot compute revision of nil plan")
	}
	cp := *plan
	cp.PlanRevision = ""
	raw, err := encodePlanJSON(&cp, false)
	if err != nil {
		return "", fmt.Errorf("lang: encode plan for revision: %w", err)
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// WritePlan validates and atomically writes a plan archive.
func WritePlan(path string, plan *CompiledPlan) error {
	if err := validatePlanForWrite(plan); err != nil {
		return err
	}
	raw, err := encodePlanJSON(plan, true)
	if err != nil {
		return fmt.Errorf("lang: encode plan archive: %w", err)
	}
	dir := planArchiveDir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: plan archives are written to caller-visible directories with standard 0755 permissions.
		return fmt.Errorf("lang: create plan directory %q: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".nervplan-*.tmp")
	if err != nil {
		return fmt.Errorf("lang: create temporary plan archive: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := writePlanTempFile(tmp, raw); err != nil {
		return err
	}
	if err := replacePlanFile(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// LoadPlan reads and validates a plan archive.
func LoadPlan(path string) (*CompiledPlan, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: path is supplied by the caller to load a plan archive.
	if err != nil {
		return nil, fmt.Errorf("lang: read plan archive %q: %w", path, err)
	}
	var plan CompiledPlan
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&plan); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPlanCorrupted, err)
	}
	if err := ensureNoTrailingJSON(dec); err != nil {
		return nil, err
	}
	if plan.FormatVersion != PlanFormatVersion {
		return nil, fmt.Errorf("%w: unsupported format_version %d", ErrPlanCorrupted, plan.FormatVersion)
	}
	revision, err := ComputePlanRevision(&plan)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPlanCorrupted, err)
	}
	if revision != plan.PlanRevision {
		return nil, fmt.Errorf("%w: plan_revision mismatch", ErrPlanCorrupted)
	}
	return &plan, nil
}

func validatePlanForWrite(plan *CompiledPlan) error {
	if plan == nil {
		return fmt.Errorf("%w: nil plan", ErrPlanCorrupted)
	}
	if plan.FormatVersion != PlanFormatVersion {
		return fmt.Errorf("%w: unsupported format_version %d", ErrPlanCorrupted, plan.FormatVersion)
	}
	revision, err := ComputePlanRevision(plan)
	if err != nil {
		return err
	}
	if revision != plan.PlanRevision {
		return fmt.Errorf("%w: plan_revision mismatch", ErrPlanCorrupted)
	}
	return nil
}

func encodePlanJSON(plan *CompiledPlan, indent bool) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if indent {
		enc.SetIndent("", "  ")
	}
	if err := enc.Encode(plan); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writePlanTempFile(tmp *os.File, raw []byte) error {
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("lang: write plan archive: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("lang: sync plan archive: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("lang: close plan archive: %w", err)
	}
	return nil
}

func replacePlanFile(tmpPath, path string) error {
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("lang: replace plan archive %q: %w", path, err)
	}
	return nil
}

func planArchiveDir(path string) string {
	dir, _ := filepath.Split(path)
	if dir == "" {
		return "."
	}
	return dir
}

func ensureNoTrailingJSON(dec *json.Decoder) error {
	var trailing struct{}
	err := dec.Decode(&trailing)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("%w: trailing JSON value after plan archive", ErrPlanCorrupted)
	}
	return fmt.Errorf("%w: %w", ErrPlanCorrupted, err)
}
