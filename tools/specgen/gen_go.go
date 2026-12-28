package specgen

import "errors"

// GoGenOptions controls the package used for generated actor source.
type GoGenOptions struct {
	PackageName string
	OutPkgPath  string
}

var errGoGenPending = errors.New("specgen: Go backend not implemented")

// GenerateGo renders a validated actor spec as Go source.
func GenerateGo(_ *ActorSpecIR, _ GoGenOptions) ([]byte, error) {
	return nil, errGoGenPending
}

// CheckDrift compares generated source with its on-disk counterpart.
func CheckDrift(_ string, _ []byte) error {
	return errGoGenPending
}
