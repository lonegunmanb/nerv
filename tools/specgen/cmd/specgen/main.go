package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/lonegunmanb/nerv/tools/specgen"
)

func main() {
	if err := run(os.Args[1:], os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("specgen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	specPath := fs.String("spec", "", "path to actor spec Go file")
	goOut := fs.String("go-out", "", "path to generated Go output")
	tlaOut := fs.String("tla-out", "", "directory for generated TLA+ model and config")
	pkg := fs.String("pkg", "", "override generated package name")
	outPkgPath := fs.String("out-pkg-path", "", "import path of the output package")
	check := fs.Bool("check", false, "check generated file for drift without writing")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" || (strings.TrimSpace(*goOut) == "" && strings.TrimSpace(*tlaOut) == "") {
		return errors.New("specgen: --spec and at least one of --go-out or --tla-out are required")
	}
	restore := func() {}
	var err error
	if *goOut != "" {
		restore, err = excludeGeneratedOutput(*specPath, *goOut)
	}
	if err != nil {
		return fmt.Errorf("specgen: prepare load overlay: %w", err)
	}
	ir, err := specgen.LoadAndValidate(*specPath)
	restore()
	if err != nil {
		return fmt.Errorf("specgen: load spec: %w", err)
	}
	if *goOut != "" {
		src, genErr := specgen.GenerateGo(ir, specgen.GoGenOptions{PackageName: *pkg, OutPkgPath: *outPkgPath})
		if genErr != nil {
			return genErr
		}
		if *check {
			if driftErr := specgen.CheckDrift(*goOut, src); driftErr != nil {
				return driftErr
			}
		} else if writeErr := writeFileAtomic(*goOut, src); writeErr != nil {
			return writeErr
		}
	}
	if *tlaOut != "" {
		tla, cfg, genErr := specgen.GenerateTLA(ir)
		if genErr != nil {
			return genErr
		}
		tlaPath := filepath.Join(*tlaOut, ir.ActorName+".tla")
		cfgPath := filepath.Join(*tlaOut, ir.ActorName+".cfg")
		if *check {
			if driftErr := specgen.CheckDrift(tlaPath, tla); driftErr != nil {
				return driftErr
			}
			return specgen.CheckDrift(cfgPath, cfg)
		}
		if mkdirErr := os.MkdirAll(*tlaOut, 0o755); mkdirErr != nil {
			return mkdirErr
		}
		if writeErr := writeFileAtomic(tlaPath, tla); writeErr != nil {
			return writeErr
		}
		return writeFileAtomic(cfgPath, cfg)
	}
	return nil
}

func excludeGeneratedOutput(specPath, outPath string) (func(), error) {
	noop := func() {}
	absOut, err := filepath.Abs(outPath)
	if err != nil {
		return noop, err
	}
	absOut = filepath.Clean(absOut)
	info, err := os.Lstat(absOut)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return noop, nil
		}
		return noop, err
	}
	if info.IsDir() {
		return noop, nil
	}
	absSpec, err := filepath.Abs(specPath)
	if err != nil {
		return noop, err
	}
	specDir := filepath.Dir(filepath.Clean(absSpec))
	payload, err := json.Marshal(struct {
		Replace map[string]string `json:"Replace"`
	}{Replace: map[string]string{absOut: ""}})
	if err != nil {
		return noop, err
	}
	overlayPath, cleanup, err := createOverlayFile(specDir, payload)
	overlayArg := ""
	if err == nil {
		overlayArg = filepath.Base(overlayPath)
	} else {
		overlayPath, cleanup, err = createOverlayFile("", payload)
		if err != nil {
			return noop, err
		}
		if strings.ContainsAny(overlayPath, " \t\r\n") {
			cleanup()
			return noop, errors.New("overlay path contains whitespace and GOFLAGS cannot quote it")
		}
		overlayArg = overlayPath
	}
	old, hadOld := os.LookupEnv("GOFLAGS")
	next := strings.TrimSpace(old + " -overlay=" + overlayArg)
	if next == "" {
		next = "-overlay=" + overlayArg
	}
	if err := os.Setenv("GOFLAGS", next); err != nil {
		cleanup()
		return noop, err
	}
	return func() {
		if hadOld {
			_ = os.Setenv("GOFLAGS", old)
		} else {
			_ = os.Unsetenv("GOFLAGS")
		}
		cleanup()
	}, nil
}

func createOverlayFile(dir string, payload []byte) (string, func(), error) {
	file, err := os.CreateTemp(dir, ".specgen-overlay-*.json")
	if err != nil {
		return "", func() {}, err
	}
	path := file.Name()
	cleanup := func() { _ = os.Remove(path) }
	if _, err := file.Write(payload); err != nil {
		_ = file.Close()
		cleanup()
		return "", func() {}, err
	}
	if err := file.Close(); err != nil {
		cleanup()
		return "", func() {}, err
	}
	return path, cleanup, nil
}

func writeFileAtomic(dst string, data []byte) error {
	normalized := bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	existed := false
	if info, err := os.Lstat(dst); err == nil {
		if info.IsDir() {
			return fmt.Errorf("specgen: output path %q is a directory", dst)
		}
		existed = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("specgen: inspect output path %q: %w", dst, err)
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("specgen: create output directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".specgen-*.tmp")
	if err != nil {
		return fmt.Errorf("specgen: create temporary file: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if _, err := tmp.Write(normalized); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("specgen: write temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("specgen: close temporary file: %w", err)
	}
	if runtime.GOOS == "windows" && existed {
		if err := os.Remove(dst); err != nil {
			return fmt.Errorf("specgen: remove existing output: %w", err)
		}
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return fmt.Errorf("specgen: replace output: %w", err)
	}
	return nil
}
