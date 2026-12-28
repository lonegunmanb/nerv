package specgen

import "errors"

var errPendingImplementation = errors.New("specgen: pending implementation")

// ParseSpecFile parses a Go actor specification into its intermediate representation.
func ParseSpecFile(_ string) (*ActorSpecIR, error) {
	return nil, errPendingImplementation
}

// LoadAndValidate parses and validates a Go actor specification.
func LoadAndValidate(path string) (*ActorSpecIR, error) {
	ir, err := ParseSpecFile(path)
	if err != nil {
		return nil, err
	}
	if err := ValidateIR(ir); err != nil {
		return nil, err
	}
	return ir, nil
}
