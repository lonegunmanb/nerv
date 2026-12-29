package lang

import "errors"

// ErrPlanCorrupted signals an invalid or modified plan archive.
var ErrPlanCorrupted = errors.New("lang: compiled plan corrupted or tampered")

var errPlanPending = errors.New("lang: plan implementation pending")

// ComputePlanRevision computes the canonical SHA-256 revision of a plan.
func ComputePlanRevision(_ *CompiledPlan) (string, error) {
	return "", errPlanPending
}

// WritePlan validates and atomically writes a plan archive.
func WritePlan(_ string, _ *CompiledPlan) error {
	return errPlanPending
}

// LoadPlan reads and validates a plan archive.
func LoadPlan(_ string) (*CompiledPlan, error) {
	return nil, errPlanPending
}
