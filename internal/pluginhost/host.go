// Package pluginhost manages external nerv provider plugins launched as
// hashicorp/go-plugin gRPC subprocesses.
package pluginhost

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	defaultMaxRestarts        = 3
	defaultInitialBackoff     = 100 * time.Millisecond
	defaultMaxBackoff         = 5 * time.Second
	defaultStartupTimeout     = 10 * time.Second
	defaultHealthCheckTimeout = 3 * time.Second

	pluginFilenamePrefix = "nerv-provider-"
)

var (
	// ErrHostClosed is returned when work is attempted against a closed Host.
	ErrHostClosed = errors.New("pluginhost: host closed")
	// ErrPluginRestartExhausted is returned once a plugin has exceeded its
	// configured restart budget.
	ErrPluginRestartExhausted = errors.New("pluginhost: plugin restart exhausted")
	// ErrPluginIdentityMismatch is returned when a replacement process
	// advertises a different provider identity than the registered provider.
	ErrPluginIdentityMismatch = errors.New("pluginhost: plugin identity mismatch")
	// ErrJudgeRebindRequired is returned when a restarted judge changes its
	// endpoint trust, host, or judge kind and must be reauthorized.
	ErrJudgeRebindRequired = errors.New("pluginhost: judge rebind required")

	pluginNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	baseAllowedEnv    = []string{
		"PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC",
		"TEMP", "TMP", "HOME", "USERPROFILE", "LANG", "LC_ALL", "TZ",
	}
	forbiddenCredentialSuffixes = []string{
		"_TOKEN", "_KEY", "_API_KEY", "_SECRET", "_PASSWORD", "_PASSWD", "_CREDENTIAL", "_PRIVATE_KEY",
	}
	forbiddenCredentialExact = []string{
		"TOKEN", "API_KEY", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL",
	}
)

// PluginSpec describes one external provider plugin executable.
type PluginSpec struct {
	Name string
	Path string
	Args []string
}

// HostConfig configures external plugin discovery, launch, health checking,
// restart policy, and environment isolation.
type HostConfig struct {
	PluginDir          string
	Plugins            []PluginSpec
	MaxRestarts        int
	InitialBackoff     time.Duration
	MaxBackoff         time.Duration
	StartupTimeout     time.Duration
	HealthCheckTimeout time.Duration
	ExtraAllowedEnv    []string
}

type discoveredPlugin struct {
	spec     PluginSpec
	scanRoot string
}

// Host owns the lifecycle of all discovered external provider plugins.
type Host struct {
	cfg       HostConfig
	providers map[string]*managedProvider
	order     []string

	startSem  chan struct{}
	mu        sync.Mutex
	started   bool
	closed    bool
	closeDone chan struct{}
}

// NewHost validates configuration and discovers all configured plugins without
// spawning any subprocesses.
func NewHost(cfg HostConfig) (*Host, error) {
	cfg = normalizeHostConfig(cfg)
	specs, err := discoverPlugins(cfg)
	if err != nil {
		return nil, err
	}
	providers := make(map[string]*managedProvider, len(specs))
	order := make([]string, 0, len(specs))
	for _, discovered := range specs {
		providers[discovered.spec.Name] = newManagedProvider(discovered.spec, discovered.scanRoot, cfg)
		order = append(order, discovered.spec.Name)
	}
	return &Host{cfg: cfg, providers: providers, order: order, startSem: make(chan struct{}, 1)}, nil
}

func normalizeHostConfig(cfg HostConfig) HostConfig {
	if cfg.MaxRestarts <= 0 {
		cfg.MaxRestarts = defaultMaxRestarts
	}
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = defaultInitialBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = defaultStartupTimeout
	}
	if cfg.HealthCheckTimeout <= 0 {
		cfg.HealthCheckTimeout = defaultHealthCheckTimeout
	}
	cfg.Plugins = slices.Clone(cfg.Plugins)
	for i := range cfg.Plugins {
		cfg.Plugins[i].Args = slices.Clone(cfg.Plugins[i].Args)
	}
	cfg.ExtraAllowedEnv = slices.Clone(cfg.ExtraAllowedEnv)
	return cfg
}

// Start launches every discovered plugin and completes the go-plugin handshake.
func (h *Host) Start(ctx context.Context) error {
	select {
	case h.startSem <- struct{}{}:
		defer func() { <-h.startSem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	if h.started {
		h.mu.Unlock()
		return nil
	}
	providers := h.snapshotLocked()
	h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	started := make([]*managedProvider, 0, len(providers))
	for _, p := range providers {
		if err := ctx.Err(); err != nil {
			rollbackProviderSlice(started)
			return err
		}
		if err := p.start(ctx); err != nil {
			rollbackProviderSlice(started)
			return err
		}
		started = append(started, p)
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	h.started = true
	h.mu.Unlock()
	return nil
}

// RegisterAll registers every started plugin provider into reg. Provider
// identity, schema validity, and destination collisions are preflighted before
// the destination registry is mutated.
func (h *Host) RegisterAll(reg *plugin.Registry) error {
	if reg == nil {
		return errors.New("pluginhost: registry must not be nil")
	}
	h.mu.Lock()
	closed := h.closed
	providers := h.snapshotLocked()
	h.mu.Unlock()
	if closed {
		return ErrHostClosed
	}
	for _, p := range providers {
		if err := p.readyForRegistration(); err != nil {
			return err
		}
	}

	preflight := plugin.NewRegistry()
	seenNames := make(map[string]struct{}, len(providers))
	for _, p := range providers {
		name := p.Name()
		if _, duplicate := seenNames[name]; duplicate {
			return fmt.Errorf("pluginhost: register provider %q: %w", name, plugin.ErrProviderAlreadyRegistered)
		}
		seenNames[name] = struct{}{}
		if _, exists := reg.Get(name); exists {
			return fmt.Errorf("pluginhost: register provider %q: %w", name, plugin.ErrProviderAlreadyRegistered)
		}
		if err := preflight.Register(p); err != nil {
			return fmt.Errorf("pluginhost: register provider %q: %w", p.spec.Name, err)
		}
	}
	for _, p := range providers {
		if err := reg.Register(p); err != nil {
			return fmt.Errorf("pluginhost: register provider %q: %w", p.spec.Name, err)
		}
	}
	return nil
}

// Health probes every plugin and maps its configured name to the probe error.
func (h *Host) Health(ctx context.Context) map[string]error {
	h.mu.Lock()
	providers := h.snapshotLocked()
	h.mu.Unlock()
	results := make(map[string]error, len(providers))
	if len(providers) == 0 {
		return results
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, p := range providers {
		wg.Add(1)
		go func(p *managedProvider) {
			defer wg.Done()
			err := p.healthCheck(ctx, h.cfg.HealthCheckTimeout)
			mu.Lock()
			results[p.spec.Name] = err
			mu.Unlock()
		}(p)
	}
	wg.Wait()
	return results
}

// PluginPID returns the current subprocess PID for the named plugin.
func (h *Host) PluginPID(name string) (int, bool) {
	h.mu.Lock()
	p, ok := h.providers[name]
	closed := h.closed
	h.mu.Unlock()
	if !ok || closed {
		return 0, false
	}
	return p.pidValue()
}

// Restarts reports the number of replacement launches attempted for the named
// plugin.
func (h *Host) Restarts(name string) (int, bool) {
	h.mu.Lock()
	p, ok := h.providers[name]
	h.mu.Unlock()
	if !ok {
		return 0, false
	}
	return p.restartCount()
}

// Close gracefully terminates all plugin subprocesses. A nil return means all
// launches and cleanup have finished; individual caller deadlines only bound
// waiting, not the cleanup itself.
func (h *Host) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		h.beginClose()
		return err
	}

	h.mu.Lock()
	if h.closed {
		done := h.closeDone
		h.mu.Unlock()
		return waitForClose(ctx, done)
	}
	h.closed = true
	done := make(chan struct{})
	h.closeDone = done
	providers := h.snapshotLocked()
	h.mu.Unlock()

	for _, p := range providers {
		p.beginClose()
	}
	go func() {
		for _, p := range providers {
			p.waitClosed()
		}
		close(done)
	}()
	return waitForClose(ctx, done)
}

func (h *Host) beginClose() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	done := make(chan struct{})
	h.closeDone = done
	providers := h.snapshotLocked()
	h.mu.Unlock()
	for _, p := range providers {
		p.beginClose()
	}
	go func() {
		for _, p := range providers {
			p.waitClosed()
		}
		close(done)
	}()
}

func waitForClose(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Host) snapshotLocked() []*managedProvider {
	providers := make([]*managedProvider, 0, len(h.order))
	for _, name := range h.order {
		if p, ok := h.providers[name]; ok {
			providers = append(providers, p)
		}
	}
	return providers
}

func rollbackProviderSlice(providers []*managedProvider) {
	for _, p := range providers {
		p.rollbackStart()
	}
}

func discoverPlugins(cfg HostConfig) ([]discoveredPlugin, error) {
	seen := make(map[string]struct{}, len(cfg.Plugins))
	out := make([]discoveredPlugin, 0, len(cfg.Plugins))
	add := func(discovered discoveredPlugin) error {
		if _, duplicate := seen[discovered.spec.Name]; duplicate {
			return fmt.Errorf("pluginhost: duplicate plugin name %q", discovered.spec.Name)
		}
		seen[discovered.spec.Name] = struct{}{}
		out = append(out, discovered)
		return nil
	}
	for _, spec := range cfg.Plugins {
		validated, err := validateExplicitSpec(spec)
		if err != nil {
			return nil, err
		}
		if err := add(discoveredPlugin{spec: validated}); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(cfg.PluginDir) == "" {
		return out, nil
	}
	discovered, err := scanPluginDir(cfg.PluginDir)
	if err != nil {
		return nil, err
	}
	for _, entry := range discovered {
		if err := add(entry); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func validateExplicitSpec(spec PluginSpec) (PluginSpec, error) {
	if err := validatePluginName(spec.Name); err != nil {
		return PluginSpec{}, err
	}
	path := strings.TrimSpace(spec.Path)
	if path == "" {
		return PluginSpec{}, fmt.Errorf("pluginhost: plugin %q path must not be empty", spec.Name)
	}
	if hasParentTraversal(path) {
		return PluginSpec{}, fmt.Errorf("pluginhost: plugin %q path %q contains parent traversal", spec.Name, spec.Path)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return PluginSpec{}, fmt.Errorf("pluginhost: plugin %q resolve path: %w", spec.Name, err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return PluginSpec{}, fmt.Errorf("pluginhost: plugin %q: %w", spec.Name, err)
	}
	if !info.Mode().IsRegular() {
		return PluginSpec{}, fmt.Errorf("pluginhost: plugin %q path %q must be a regular file", spec.Name, path)
	}
	spec.Path = absPath
	spec.Args = slices.Clone(spec.Args)
	return spec, nil
}

func validatePluginName(name string) error {
	if name == "" {
		return errors.New("pluginhost: plugin name must not be empty")
	}
	if name == "." || name == ".." || strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("pluginhost: invalid plugin name %q", name)
	}
	if !pluginNamePattern.MatchString(name) {
		return fmt.Errorf("pluginhost: invalid plugin name %q", name)
	}
	return nil
}

func hasParentTraversal(path string) bool {
	for _, part := range strings.Split(filepath.ToSlash(path), "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func scanPluginDir(dir string) ([]discoveredPlugin, error) {
	if hasParentTraversal(dir) {
		return nil, fmt.Errorf("pluginhost: plugin directory %q contains parent traversal", dir)
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: resolve plugin directory: %w", err)
	}
	realDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: resolve plugin directory: %w", err)
	}
	info, err := os.Stat(realDir)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: plugin directory: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("pluginhost: plugin directory %q is not a directory", dir)
	}
	entries, err := os.ReadDir(realDir)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: read plugin directory: %w", err)
	}
	specs := make([]discoveredPlugin, 0, len(entries))
	for _, entry := range entries {
		filename := entry.Name()
		if !strings.HasPrefix(filename, pluginFilenamePrefix) {
			continue
		}
		name, ok := pluginNameFromFilename(filename)
		if !ok {
			return nil, fmt.Errorf("pluginhost: invalid plugin filename %q", filename)
		}
		entryPath := filepath.Join(realDir, filename)
		if _, err := resolveScannedPath(realDir, entryPath); err != nil {
			return nil, fmt.Errorf("pluginhost: plugin %q: %w", filename, err)
		}
		specs = append(specs, discoveredPlugin{
			spec:     PluginSpec{Name: name, Path: entryPath},
			scanRoot: realDir,
		})
	}
	return specs, nil
}

func resolveScannedPath(scanRoot, entryPath string) (string, error) {
	if err := ensureWithinDir(scanRoot, entryPath); err != nil {
		return "", err
	}
	realPath, err := filepath.EvalSymlinks(entryPath)
	if err != nil {
		return "", fmt.Errorf("resolve plugin %q: %w", entryPath, err)
	}
	if err := ensureWithinDir(scanRoot, realPath); err != nil {
		return "", err
	}
	info, err := os.Stat(realPath)
	if err != nil {
		return "", fmt.Errorf("stat plugin %q: %w", entryPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("plugin entry %q must be a regular file", entryPath)
	}
	return realPath, nil
}

func pluginNameFromFilename(filename string) (string, bool) {
	rest, ok := strings.CutPrefix(filename, pluginFilenamePrefix)
	if !ok {
		return "", false
	}
	if strings.HasSuffix(strings.ToLower(rest), ".exe") {
		rest = rest[:len(rest)-len(".exe")]
	}
	if validatePluginName(rest) != nil {
		return "", false
	}
	return rest, true
}

func ensureWithinDir(root, candidate string) error {
	rel, err := filepath.Rel(root, candidate)
	if err != nil {
		return fmt.Errorf("path %q is not relative to plugin directory: %w", candidate, err)
	}
	if filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("path %q escapes plugin directory", candidate)
	}
	return nil
}

func isForbiddenCredentialEnv(key string) bool {
	upper := strings.ToUpper(strings.TrimSpace(key))
	if upper == "" {
		return false
	}
	if slices.Contains(forbiddenCredentialExact, upper) {
		return true
	}
	for _, suffix := range forbiddenCredentialSuffixes {
		if strings.HasSuffix(upper, suffix) {
			return true
		}
	}
	return false
}

func sanitizedEnv(environ []string, extraAllowed []string) []string {
	allowed := make(map[string]struct{}, len(baseAllowedEnv)+len(extraAllowed))
	for _, key := range baseAllowedEnv {
		if isForbiddenCredentialEnv(key) {
			continue
		}
		allowed[strings.ToUpper(key)] = struct{}{}
	}
	for _, key := range extraAllowed {
		key = strings.TrimSpace(key)
		if key == "" || isForbiddenCredentialEnv(key) {
			continue
		}
		allowed[strings.ToUpper(key)] = struct{}{}
	}
	out := make([]string, 0, len(allowed))
	for _, entry := range environ {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || isForbiddenCredentialEnv(key) {
			continue
		}
		if _, keep := allowed[strings.ToUpper(key)]; !keep {
			continue
		}
		out = append(out, entry)
	}
	return out
}
