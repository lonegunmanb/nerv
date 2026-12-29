// Package lang contains the nerv configuration compiler front end.
package lang

import (
	"context"
	"errors"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty/function"
)

const ConfigSuffix = ".nerv.hcl"

var (
	ErrNoConfigFiles         = errors.New("lang: no .nerv.hcl files found")
	errPendingImplementation = errors.New("lang: pending implementation in next worker")
)

type SourceFile struct {
	Path   string
	Source []byte
}

type LoadedConfig struct {
	BaseDir string
	Files   []SourceFile
	Blocks  []*golden.HclBlock
}

func LoadDirectory(_ context.Context, _ string) (LoadedConfig, hcl.Diagnostics, error) {
	return LoadedConfig{}, nil, errPendingImplementation
}

func LoadSourceBytes(_ string, _ []byte) (LoadedConfig, hcl.Diagnostics, error) {
	return LoadedConfig{}, nil, errPendingImplementation
}

func NewBaseConfig(_ context.Context, _ string, _ map[string]function.Function) *golden.BaseConfig {
	return nil
}
