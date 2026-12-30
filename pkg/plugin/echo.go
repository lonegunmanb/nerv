package plugin

type Marker struct {
	OriginID    string
	OperationID string
}

func FormatMarkers(string, string) (string, error) { return "", errSDKPending }
func ExtractMarkers(string) (string, string, bool) { return "", "", false }
func ExtractAllMarkers(string) []Marker            { return nil }

type EchoGuardOptions struct {
	OriginID         string
	TrustedSenderIDs []string
	MaxTrackedOps    int
}

type EchoGuard struct{}

func NewEchoGuard(EchoGuardOptions) (*EchoGuard, error) { return &EchoGuard{}, nil }
func (*EchoGuard) RecordOperation(string) error         { return errSDKPending }
func (*EchoGuard) IsSelfEcho(string, string) bool       { return false }
