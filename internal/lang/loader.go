// Package lang contains the nerv configuration compiler front end.
package lang

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty/function"
)

const ConfigSuffix = ".nerv.hcl"

var ErrNoConfigFiles = errors.New("lang: no .nerv.hcl files found")

type SourceFile struct {
	Path   string
	Source []byte
}

type LoadedConfig struct {
	BaseDir string
	Files   []SourceFile
	Blocks  []*golden.HclBlock
}

func LoadDirectory(ctx context.Context, dir string) (LoadedConfig, hcl.Diagnostics, error) {
	if err := ctx.Err(); err != nil {
		return LoadedConfig{}, nil, err
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		return LoadedConfig{}, nil, fmt.Errorf("lang: resolve directory %q: %w", dir, err)
	}
	absDir = filepath.Clean(absDir)

	info, err := os.Stat(absDir)
	if err != nil {
		return LoadedConfig{}, nil, fmt.Errorf("lang: stat directory %q: %w", absDir, err)
	}
	if !info.IsDir() {
		return LoadedConfig{}, nil, fmt.Errorf("lang: %q is not a directory", absDir)
	}

	entries, err := os.ReadDir(absDir)
	if err != nil {
		return LoadedConfig{}, nil, fmt.Errorf("lang: read directory %q: %w", absDir, err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ConfigSuffix) {
			continue
		}
		path := filepath.Join(absDir, name)
		fileInfo, statErr := os.Stat(path)
		if statErr != nil {
			if errors.Is(statErr, fs.ErrNotExist) && isSymlinkEntry(entry) {
				continue
			}
			return LoadedConfig{}, nil, fmt.Errorf("lang: stat config file %q: %w", path, statErr)
		}
		if !fileInfo.Mode().IsRegular() {
			continue
		}
		names = append(names, name)
	}
	slices.Sort(names)
	if len(names) == 0 {
		return LoadedConfig{BaseDir: absDir}, nil, ErrNoConfigFiles
	}

	loaded := LoadedConfig{
		BaseDir: absDir,
		Files:   make([]SourceFile, 0, len(names)),
	}
	var diags hcl.Diagnostics
	for _, name := range names {
		path := filepath.Join(absDir, name)
		src, readErr := os.ReadFile(path) //nolint:gosec // G304: path is resolved from the caller-supplied config directory and filtered to regular .nerv.hcl files.
		if readErr != nil {
			return loaded, diags, fmt.Errorf("lang: read config file %q: %w", path, readErr)
		}
		loaded.Files = append(loaded.Files, SourceFile{Path: path, Source: src})
		blocks, fileDiags := parseConfigFile(path, src)
		diags = append(diags, fileDiags...)
		loaded.Blocks = append(loaded.Blocks, blocks...)
	}
	return loaded, diags, nil
}

func LoadSourceBytes(filename string, src []byte) (LoadedConfig, hcl.Diagnostics, error) {
	baseDir := ""
	if strings.TrimSpace(filename) == "" {
		filename = "<memory>.nerv.hcl"
	} else {
		baseDir = filepath.Dir(filename)
	}

	blocks, diags := parseConfigFile(filename, src)
	return LoadedConfig{
		BaseDir: baseDir,
		Files:   []SourceFile{{Path: filename, Source: src}},
		Blocks:  blocks,
	}, diags, nil
}

func NewBaseConfig(ctx context.Context, baseDir string, overrideFuncs map[string]function.Function) *golden.BaseConfig {
	cfg := golden.NewBasicConfigFromArgs(golden.NewBaseConfigArgs{
		Basedir:         baseDir,
		Ctx:             ctx,
		DslAbbreviation: "nerv",
		DslFullName:     "nerv",
	})
	cfg.OverrideFunctions = maps.Clone(overrideFuncs)
	return cfg
}

func isSymlinkEntry(entry fs.DirEntry) bool {
	if entry.Type()&fs.ModeSymlink != 0 {
		return true
	}
	info, err := entry.Info()
	return err == nil && info.Mode()&fs.ModeSymlink != 0
}

func parseConfigFile(path string, src []byte) ([]*golden.HclBlock, hcl.Diagnostics) {
	parsed, syntaxDiags := hclsyntax.ParseConfig(src, path, hcl.InitialPos)
	if syntaxDiags.HasErrors() {
		return nil, syntaxDiags
	}

	var diags hcl.Diagnostics
	if len(syntaxDiags) > 0 {
		diags = append(diags, syntaxDiags...)
	}

	syntaxBody, ok := parsed.Body.(*hclsyntax.Body)
	if !ok {
		subject := hcl.Range{Filename: path, Start: hcl.InitialPos, End: hcl.InitialPos}
		diags = append(diags, &hcl.Diagnostic{
			Severity: hcl.DiagError,
			Summary:  "Unexpected HCL body type",
			Detail:   fmt.Sprintf("expected *hclsyntax.Body, got %T", parsed.Body),
			Subject:  &subject,
		})
		return nil, diags
	}

	attrNames := make([]string, 0, len(syntaxBody.Attributes))
	for name := range syntaxBody.Attributes {
		attrNames = append(attrNames, name)
	}
	slices.Sort(attrNames)
	for _, name := range attrNames {
		attr := syntaxBody.Attributes[name]
		subject := attr.NameRange
		diags = append(diags, &hcl.Diagnostic{
			Severity: hcl.DiagError,
			Summary:  "Unsupported top-level attribute",
			Detail:   fmt.Sprintf("top-level attribute %q is not allowed; wrap configuration in a block", attr.Name),
			Subject:  &subject,
		})
	}

	writeFile, writeDiags := hclwrite.ParseConfig(src, path, hcl.InitialPos)
	if writeDiags.HasErrors() {
		diags = append(diags, writeDiags...)
		return nil, diags
	}
	if len(writeDiags) > 0 {
		diags = append(diags, writeDiags...)
	}

	blocks := golden.AsHclBlocks(syntaxBody.Blocks, writeFile.Body().Blocks())
	return blocks, diags
}
