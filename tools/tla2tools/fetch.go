// Package tla2tools provides the developer toolchain's pinned TLC artifact API.
package tla2tools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	PinnedURL    = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.1/tla2tools.jar"
	PinnedSHA256 = "d532ba31aafe17afba1130f92410d9257454ff7393d1eb2fe032f0c07f352da5"
	URLEnvVar    = "NERV_TLA2TOOLS_URL"
	PathEnvVar   = "TLA2TOOLS_JAR"

	downloadTimeout = 2 * time.Minute
)

// ResolveJarPath returns the TLA2TOOLS_JAR override when set, otherwise defaultPath.
func ResolveJarPath(defaultPath string) string {
	if override := os.Getenv(PathEnvVar); override != "" {
		return override
	}
	return defaultPath
}

// VerifyFileSHA256 streams path through SHA-256 and compares it case-insensitively with expectedHex.
func VerifyFileSHA256(path, expectedHex string) error {
	//nolint:gosec // G304: the JAR path is supplied by the caller from the workspace or TLA2TOOLS_JAR.
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = file.Close() }()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return fmt.Errorf("hash %s: %w", path, err)
	}
	actual := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actual, expectedHex) {
		return fmt.Errorf("sha256 mismatch for %s: got %s, want %s", path, actual, expectedHex)
	}
	return nil
}

// EnsureWithChecksum downloads downloadURL into jarPath unless an existing file already matches expectedSHA256.
func EnsureWithChecksum(ctx context.Context, jarPath, downloadURL, expectedSHA256 string, logW io.Writer) error {
	if err := VerifyFileSHA256(jarPath, expectedSHA256); err == nil {
		logMessage(logW, "tla2tools: verified existing %s\n", jarPath)
		return nil
	}
	if preinstalled := os.Getenv(PathEnvVar); preinstalled != "" && samePath(preinstalled, jarPath) {
		return fmt.Errorf("tla2tools: preinstalled %s=%s failed SHA-256 verification and will not be overwritten", PathEnvVar, jarPath)
	}
	dir := filepath.Dir(jarPath)
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: tool directories follow the standard 0755 workspace layout.
		return fmt.Errorf("create JAR directory %s: %w", dir, err)
	}
	return downloadAndPublish(ctx, jarPath, downloadURL, expectedSHA256, logW)
}

// Ensure resolves NERV_TLA2TOOLS_URL (defaulting to PinnedURL) and enforces the pinned release digest.
func Ensure(ctx context.Context, jarPath string, logW io.Writer) error {
	downloadURL := os.Getenv(URLEnvVar)
	if downloadURL == "" {
		downloadURL = PinnedURL
	}
	return EnsureWithChecksum(ctx, jarPath, downloadURL, PinnedSHA256, logW)
}

func downloadAndPublish(ctx context.Context, jarPath, downloadURL, expectedSHA256 string, logW io.Writer) error {
	downloadCtx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(downloadCtx, http.MethodGet, downloadURL, nil) //nolint:gosec // G704: downloadURL is the pinned release or an explicit NERV_TLA2TOOLS_URL override.
	if err != nil {
		return fmt.Errorf("build download request for %s: %w", downloadURL, err)
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704: the request targets the pinned release or an explicit NERV_TLA2TOOLS_URL override.
	if err != nil {
		return fmt.Errorf("download %s: %w", downloadURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: unexpected HTTP status %s", downloadURL, resp.Status)
	}

	dir := filepath.Dir(jarPath)
	tmp, err := os.CreateTemp(dir, ".tla2tools-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary JAR in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	published := false
	defer func() {
		if !published {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, hasher), resp.Body); err != nil {
		return fmt.Errorf("download %s: %w", downloadURL, err)
	}
	actual := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actual, expectedSHA256) {
		return fmt.Errorf("downloaded %s failed SHA-256 verification: got %s, want %s", downloadURL, actual, expectedSHA256)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary JAR %s: %w", tmpPath, err)
	}
	if runtime.GOOS == "windows" {
		if err := os.Remove(jarPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove existing JAR %s: %w", jarPath, err)
		}
	}
	if err := os.Rename(tmpPath, jarPath); err != nil {
		return fmt.Errorf("publish JAR %s: %w", jarPath, err)
	}
	published = true
	logMessage(logW, "tla2tools: downloaded and verified %s (%s)\n", jarPath, actual)
	return nil
}

func samePath(left, right string) bool {
	if leftInfo, leftErr := os.Stat(left); leftErr == nil { //nolint:gosec // G703: JAR paths are caller-supplied filesystem locations.
		if rightInfo, rightErr := os.Stat(right); rightErr == nil && os.SameFile(leftInfo, rightInfo) {
			return true
		}
	}
	leftDir, leftBase, leftOK := comparablePathParts(left)
	rightDir, rightBase, rightOK := comparablePathParts(right)
	return leftOK && rightOK && leftDir == rightDir && leftBase == rightBase
}

func comparablePathParts(candidate string) (string, string, bool) {
	abs, err := filepath.Abs(candidate)
	if err != nil {
		return "", "", false
	}
	abs = filepath.Clean(abs)
	parent, ok := resolveExistingPath(filepath.Dir(abs))
	if !ok {
		return "", "", false
	}
	base := filepath.Base(abs)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		parent = strings.ToLower(parent)
		base = strings.ToLower(base)
	}
	return parent, base, true
}

func resolveExistingPath(candidate string) (string, bool) {
	clean := filepath.Clean(candidate)
	var missing []string
	current := clean
	for {
		if resolved, err := filepath.EvalSymlinks(current); err == nil {
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return resolved, true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return clean, false
		}
		missing = append(missing, filepath.Base(current))
		current = parent
	}
}

func logMessage(w io.Writer, format string, args ...any) {
	if w == nil {
		return
	}
	_, _ = fmt.Fprintf(w, format, args...)
}
