package lang

import (
	"errors"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
)

type KeyType string

const (
	KeyTypeString KeyType = "string"
	KeyTypeNumber KeyType = "number"
)

type GateOnSlot struct {
	Name     string
	FromExpr hcl.Expression
	KeyExpr  hcl.Expression
	WhenExpr hcl.Expression
	Range    hcl.Range
}

type GateGCSpec struct {
	WhenExpr hcl.Expression
	IdleFor  time.Duration
	Range    hcl.Range
}

type GateBlock struct {
	Name    string
	KeyBy   KeyType
	OnSlots []GateOnSlot
	Merge   map[string]hcl.Expression
	Derived map[string]hcl.Expression
	GC      *GateGCSpec
	Range   hcl.Range
}

func (GateBlock) Address() string { return "" }

type TimeoutBlock struct {
	Name        string
	WhileExpr   hcl.Expression
	After       time.Duration
	RepeatEvery time.Duration
	Range       hcl.Range
}

func (TimeoutBlock) Address() string { return "" }

type NeuronInput struct {
	Name            string
	FromExpr        hcl.Expression
	KeyExpr         hcl.Expression
	ScoreExpr       hcl.Expression
	WhenExpr        hcl.Expression
	EvidenceKeyExpr hcl.Expression
	Range           hcl.Range
}

type NeuronEmit struct {
	Name  string
	Attrs map[string]hcl.Expression
	Range hcl.Range
}

type NeuronBlock struct {
	Name      string
	KeyBy     KeyType
	Threshold float64
	Decay     time.Duration
	Cooldown  time.Duration
	Inputs    []NeuronInput
	Emits     []NeuronEmit
	Range     hcl.Range
}

func (NeuronBlock) Address() string { return "" }

type KernelBlocks struct {
	Gates    []GateBlock
	Timeouts []TimeoutBlock
	Neurons  []NeuronBlock
}

func ParseDuration(string) (time.Duration, error) {
	return 0, errors.New("lang: ParseDuration is not implemented")
}

func DecodeKernelBlocks([]*golden.HclBlock) (KernelBlocks, hcl.Diagnostics) {
	return KernelBlocks{}, nil
}
