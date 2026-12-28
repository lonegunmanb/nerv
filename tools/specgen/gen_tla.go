package specgen

import "errors"

// GenerateTLA renders a validated actor specification as a TLC model and config.
// The renderer is implemented in the following implementation slice.
func GenerateTLA(ir *ActorSpecIR) (tlaBytes, cfgBytes []byte, err error) {
	if ir == nil {
		return nil, nil, errors.New("specgen: nil actor spec IR")
	}
	return nil, nil, errors.New("specgen: TLA generation pending implementation in next worker")
}
