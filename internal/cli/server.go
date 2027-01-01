package cli

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/webui"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/spf13/cobra"
)

const (
	staticUnitID         = "static"
	opHandlerCapacity    = 1024
	shutdownBudget       = 10 * time.Second
	actionRouteActorType = "action_route"
	actionRouteStateKey  = "route"
)

func newServerCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "server",
		Short: "Run the headless nerv local daemon",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServer(cmd, opts)
		},
	}
	cmd.Flags().Bool("dev", false, "Run in local dev mode (required)")
	cmd.Flags().String("config-dir", "", "Directory containing static .nerv.hcl configuration")
	cmd.Flags().String("state-dir", ".nerv", "Directory for state, watches, and database")
	cmd.Flags().String("db-driver", "sqlite", "Storage driver")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Duration("watch-sync-interval", 2*time.Second, "Interval for syncing active watches")
	cmd.Flags().Duration("reminder-interval", 500*time.Millisecond, "Interval for polling due reminders")
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().String("origin-id", "nerv", "Origin ID used for echo-guard markers")
	cmd.Flags().StringSlice("trusted-bot-id", nil, "Trusted bot sender IDs for echo filtering")
	cmd.Flags().String("listen", "", "HTTP/WS listen address (empty keeps headless mode)")
	cmd.Flags().StringSlice("api-token", nil, "Static API tokens in token:type:id form")
	cmd.Flags().Bool("allow-remote-dev", false, "Allow non-loopback --dev listeners")
	return cmd
}

type serverConfig struct {
	configDir         string
	stateDir          string
	driver            string
	dsn               string
	watchSyncInterval time.Duration
	reminderInterval  time.Duration
	nib               bool
	originID          string
	trustedBots       []string
	listen            string
	allowRemoteDev    bool
	apiTokens         []server.TokenEntry
	devMode           bool
}

type serverRuntime struct {
	engine     *engine.Engine
	watchMgr   *watch.Manager
	collectors *local.LocalCollectorHost
	loader     *planAwareUnitLoader
	schemas    *lang.SchemaRegistry
	retireMu   sync.RWMutex
	retireHook func(context.Context, string, string)
}

func (r *serverRuntime) setRetireHook(hook func(context.Context, string, string)) {
	r.retireMu.Lock()
	r.retireHook = hook
	r.retireMu.Unlock()
}

func (r *serverRuntime) publishRetired(ctx context.Context, unitID, reason string) {
	r.retireMu.RLock()
	hook := r.retireHook
	r.retireMu.RUnlock()
	if hook != nil {
		hook(ctx, unitID, reason)
	}
}

type serverComponents struct {
	deps       plugin.ProviderDeps
	providers  *plugin.Registry
	schemas    *lang.SchemaRegistry
	blobs      *local.LocalCASBlobStore
	collectors *local.LocalCollectorHost
	runner     *local.LocalActionRunner
	bridge     *pluginActionBridge
}

func parseServerConfig(cmd *cobra.Command) (serverConfig, error) {
	dev, err := cmd.Flags().GetBool("dev")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if !dev {
		return serverConfig{}, &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: server requires --dev")}
	}
	configDir, err := cmd.Flags().GetString("config-dir")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	stateDir, err := cmd.Flags().GetString("state-dir")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	driver, err := cmd.Flags().GetString("db-driver")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	dsn, err := cmd.Flags().GetString("dsn")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	intervals, err := parseServerIntervals(cmd)
	if err != nil {
		return serverConfig{}, err
	}
	nib, err := cmd.Flags().GetBool("nib")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	originID, err := cmd.Flags().GetString("origin-id")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if _, err := plugin.FormatMarkers(originID, "probe"); err != nil {
		return serverConfig{}, &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: invalid --origin-id %q: %w", originID, err),
		}
	}
	trustedBots, err := cmd.Flags().GetStringSlice("trusted-bot-id")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	listenCfg, err := parseServerListenConfig(cmd, dev)
	if err != nil {
		return serverConfig{}, err
	}
	if driver == "sqlite" && dsn == "" {
		dsn = filepath.Join(stateDir, "nerv.db")
	}
	return serverConfig{
		configDir:         configDir,
		stateDir:          stateDir,
		driver:            driver,
		dsn:               dsn,
		watchSyncInterval: intervals.watchSync,
		reminderInterval:  intervals.reminder,
		nib:               nib,
		originID:          originID,
		trustedBots:       trustedBots,
		listen:            listenCfg.listen,
		allowRemoteDev:    listenCfg.allowRemoteDev,
		apiTokens:         listenCfg.apiTokens,
		devMode:           dev,
	}, nil
}

type serverIntervals struct {
	watchSync time.Duration
	reminder  time.Duration
}

func parseServerIntervals(cmd *cobra.Command) (serverIntervals, error) {
	watchSync, err := cmd.Flags().GetDuration("watch-sync-interval")
	if err != nil {
		return serverIntervals{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if watchSync <= 0 {
		return serverIntervals{}, &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: --watch-sync-interval must be positive, got %s", watchSync),
		}
	}
	reminder, err := cmd.Flags().GetDuration("reminder-interval")
	if err != nil {
		return serverIntervals{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if reminder <= 0 {
		return serverIntervals{}, &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: --reminder-interval must be positive, got %s", reminder),
		}
	}
	return serverIntervals{watchSync: watchSync, reminder: reminder}, nil
}

type serverListenConfig struct {
	listen         string
	allowRemoteDev bool
	apiTokens      []server.TokenEntry
}

func parseServerListenConfig(cmd *cobra.Command, dev bool) (serverListenConfig, error) {
	listen, err := cmd.Flags().GetString("listen")
	if err != nil {
		return serverListenConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	allowRemoteDev, err := cmd.Flags().GetBool("allow-remote-dev")
	if err != nil {
		return serverListenConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	rawTokens, err := cmd.Flags().GetStringSlice("api-token")
	if err != nil {
		return serverListenConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	apiTokens, err := parseAPITokens(rawTokens)
	if err != nil {
		return serverListenConfig{}, &ExitError{Code: ExitUsageOrValidationError, Err: err}
	}
	if listen != "" {
		if err := validateListenAddress(listen, dev, allowRemoteDev); err != nil {
			return serverListenConfig{}, &ExitError{Code: ExitUsageOrValidationError, Err: err}
		}
	}
	return serverListenConfig{
		listen:         listen,
		allowRemoteDev: allowRemoteDev,
		apiTokens:      apiTokens,
	}, nil
}

func parseAPITokens(rawTokens []string) ([]server.TokenEntry, error) {
	tokens := make([]server.TokenEntry, 0, len(rawTokens))
	for _, raw := range rawTokens {
		parts := strings.SplitN(raw, ":", 3)
		if len(parts) != 3 || strings.TrimSpace(parts[0]) == "" {
			return nil, fmt.Errorf("nerv: invalid --api-token %q: expected token:type:id", raw)
		}
		typ := store.PrincipalType(parts[1])
		if typ != store.PrincipalUser && typ != store.PrincipalAgent {
			return nil, fmt.Errorf("nerv: invalid --api-token %q: type must be user or agent", raw)
		}
		if strings.TrimSpace(parts[2]) == "" {
			return nil, fmt.Errorf("nerv: invalid --api-token %q: id must not be blank", raw)
		}
		tokens = append(tokens, server.TokenEntry{
			Token: parts[0],
			Principal: authz.Principal{
				Type: typ,
				ID:   parts[2],
			},
		})
	}
	return tokens, nil
}

func validateListenAddress(listen string, dev, allowRemoteDev bool) error {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("nerv: invalid --listen address %q: %w", listen, err)
	}
	if port == "" {
		return fmt.Errorf("nerv: invalid --listen address %q: port must not be empty", listen)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return fmt.Errorf("nerv: invalid --listen address %q: invalid port %q", listen, port)
	}
	if dev && !allowRemoteDev && !isLoopbackListenHost(host) {
		return fmt.Errorf("nerv: refusing non-loopback --dev listen address %q; use 127.0.0.1, localhost, or ::1, or explicitly pass --allow-remote-dev", listen)
	}
	return nil
}

func isLoopbackListenHost(host string) bool {
	return host == "127.0.0.1" || host == "::1" || strings.EqualFold(host, "localhost")
}

func runServer(cmd *cobra.Command, opts Options) error {
	cfg, err := parseServerConfig(cmd)
	if err != nil {
		return err
	}
	ctx := cmd.Context()
	st, err := openCLIStore(ctx, opts, cfg.driver, cfg.dsn)
	if err != nil {
		return err
	}
	stClosed := false
	defer func() {
		if !stClosed {
			_ = st.Close()
		}
	}()

	runtime, err := newServerRuntime(cfg, opts, st)
	if err != nil {
		return err
	}
	var srv *server.Server
	if cfg.listen != "" {
		srv = newHTTPServer(cfg, opts, st, runtime)
	}
	if err := startServer(ctx, cfg, runtime); err != nil {
		stClosed = true
		return abortServerStartup(ctx, runtime, st, srv, err)
	}
	if srv != nil {
		if err := srv.Start(ctx); err != nil {
			stClosed = true
			return abortServerStartup(ctx, runtime, st, srv, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: start HTTP server: %w", err)})
		}
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "listening on http://%s\n", srv.Addr()); err != nil {
			stClosed = true
			return abortServerStartup(ctx, runtime, st, srv, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: write readiness line: %w", err)})
		}
	}

	ticker := time.NewTicker(cfg.watchSyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			stClosed = true
			return shutdownServer(runtime, st, srv)
		case <-ticker.C:
			_, syncErr := runtime.watchMgr.SyncActive(ctx)
			if err := syncErr; err != nil && !errors.Is(err, context.Canceled) {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "nerv: watch sync: %v\n", err)
			}
		}
	}
}

func newHTTPServer(cfg serverConfig, opts Options, st store.Store, runtime *serverRuntime) *server.Server {
	staticFS, err := webui.DistFS()
	if err != nil {
		staticFS = nil
	}
	srv := server.New(server.ServerConfig{
		ListenAddr: cfg.listen,
		Store:      st,
		Observer:   runtime.engine,
		Mover:      runtime.watchMgr,
		DBDriver:   cfg.driver,
		StaticFS:   staticFS,
		Auth: server.AuthConfig{
			DevMode:              cfg.devMode,
			AllowViewpointSwitch: cfg.devMode,
			Tokens:               cfg.apiTokens,
		},
		Now: opts.Now,
	})
	runtime.setRetireHook(func(retireCtx context.Context, unitID, reason string) {
		publishRetiredPulse(retireCtx, st, srv.Hub(), opts.Now, unitID, reason)
	})
	return srv
}

func publishRetiredPulse(ctx context.Context, st store.Store, hub *server.WSHub, now func() time.Time, unitID, reason string) {
	if hub == nil || st == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dirPath := "/"
	var visibility store.Visibility
	if rec, found, err := st.GetUnit(ctx, unitID); err == nil && found {
		if normalized, normErr := store.NormalizeDirPath(rec.DirPath); normErr == nil {
			dirPath = normalized
		}
		visibility = rec.Visibility
	}
	timestamp := time.Now().UTC()
	if now != nil {
		timestamp = now().UTC()
	}
	hub.Publish(ctx, server.PulseEvent{
		Kind:      "unit_retired",
		UnitID:    unitID,
		DirPath:   dirPath,
		UnitVis:   visibility,
		Summary:   reason,
		Timestamp: timestamp,
	})
}

func startServer(ctx context.Context, cfg serverConfig, runtime *serverRuntime) error {
	if err := loadInitialUnits(ctx, cfg, runtime); err != nil {
		return err
	}
	if err := runtime.engine.Start(ctx); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: start runtime: %w", err)}
	}
	return nil
}

// abortServerStartup releases resources acquired before a startup failure. A
// context cancellation during startup is a graceful shutdown request, so it
// returns cleanly after cleanup instead of surfacing the cancellation as an
// error.
func abortServerStartup(ctx context.Context, runtime *serverRuntime, st store.Store, srv *server.Server, startErr error) error {
	shutdownErr := shutdownServer(runtime, st, srv)
	if ctx.Err() != nil && (errors.Is(startErr, context.Canceled) || errors.Is(startErr, context.DeadlineExceeded)) {
		return shutdownErr
	}
	return startErr
}

func newServerRuntime(cfg serverConfig, opts Options, st store.Store) (*serverRuntime, error) {
	components, err := newServerComponents(cfg, opts, st)
	if err != nil {
		return nil, err
	}

	rt := &serverRuntime{}
	var watchMgr *watch.Manager
	eng, err := engine.NewEngine(engine.EngineConfig{
		Store:                st,
		Blobs:                components.blobs,
		Collectors:           components.collectors,
		Runner:               components.runner,
		ReminderPollInterval: cfg.reminderInterval,
		Now:                  components.deps.Now,
		OnUnitRetired: func(retireCtx context.Context, unitID, reason string) error {
			rt.publishRetired(retireCtx, unitID, reason)
			if unitID == staticUnitID || watchMgr == nil {
				return nil
			}
			return watchMgr.Archive(retireCtx, unitID, reason)
		},
	})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	loader := &planAwareUnitLoader{
		engine:    eng,
		bridge:    components.bridge,
		store:     st,
		providers: components.providers,
		deps:      components.deps,
		now:       components.deps.Now,
	}
	moduleRoot := cfg.configDir
	if moduleRoot == "" {
		moduleRoot = "."
	}
	watchMgr, err = watch.NewManager(watch.ManagerOptions{
		RootDir:        filepath.Join(cfg.stateDir, "watches"),
		ModuleRoot:     moduleRoot,
		Units:          st,
		Registry:       components.schemas,
		Loader:         loader,
		ModuleResolver: buildValidateOptions(moduleRoot, cfg.stateDir, cfg.nib).ModuleResolver,
		NibEnabled:     cfg.nib,
		Now:            components.deps.Now,
	})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	rt.engine = eng
	rt.watchMgr = watchMgr
	rt.collectors = components.collectors
	rt.loader = loader
	rt.schemas = components.schemas
	return rt, nil
}

func newServerComponents(cfg serverConfig, opts Options, st store.Store) (*serverComponents, error) {
	deps, err := newServerDependencies(cfg, opts)
	if err != nil {
		return nil, err
	}
	providers := opts.Providers
	if providers == nil {
		providers = DefaultProviderRegistry()
	}
	schemas, err := buildSchemaRegistry(opts, providers)
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	blobs, err := local.NewLocalCASBlobStore(filepath.Join(cfg.stateDir, "blobs"))
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	collectors, err := local.NewLocalCollectorHost(local.CollectorHostOptions{
		Cursors: st,
		Blobs:   blobs,
		Now:     deps.Now,
	})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	runner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	bridge := newPluginActionBridge()
	bridge.setStore(st)
	bridge.setRouteRuntime(providers, deps)
	if err := registerProviderBridges(providers, collectors, runner, bridge, deps); err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return &serverComponents{
		deps:       deps,
		providers:  providers,
		schemas:    schemas,
		blobs:      blobs,
		collectors: collectors,
		runner:     runner,
		bridge:     bridge,
	}, nil
}

func newServerDependencies(cfg serverConfig, opts Options) (plugin.ProviderDeps, error) {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	secrets := opts.Secrets
	if secrets == nil {
		secrets = plugin.NewEnvSecretResolver("")
	}
	echoGuard, err := plugin.NewEchoGuard(plugin.EchoGuardOptions{
		OriginID:         cfg.originID,
		TrustedSenderIDs: cfg.trustedBots,
	})
	if err != nil {
		return plugin.ProviderDeps{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return plugin.ProviderDeps{
		Secrets:    secrets,
		Echo:       echoGuard,
		HTTPClient: opts.HTTPClient,
		Now:        now,
	}, nil
}

func loadInitialUnits(ctx context.Context, cfg serverConfig, runtime *serverRuntime) error {
	if cfg.configDir != "" {
		plan, diags, compileErr := lang.CompileDir(ctx, cfg.configDir, runtime.schemas, buildValidateOptions(cfg.configDir, cfg.stateDir, cfg.nib))
		if compileErr != nil {
			return &ExitError{Code: ExitUsageOrValidationError, Err: fmt.Errorf("nerv: compile config dir %q: %w", cfg.configDir, compileErr)}
		}
		if diags.HasErrors() || plan == nil {
			return &ExitError{Code: ExitUsageOrValidationError, Err: fmt.Errorf("nerv: compile config dir %q: %s", cfg.configDir, lang.FormatDiagnostics(diags))}
		}
		if err := runtime.loader.LoadUnit(ctx, staticUnitID, cfg.configDir, plan); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: load static config %q: %w", cfg.configDir, err)}
		}
	}
	if _, err := runtime.watchMgr.SyncActive(ctx); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: sync active watches: %w", err)}
	}
	if err := runtime.loader.bridge.hydrateOperationUnits(ctx); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: hydrate operation routes: %w", err)}
	}
	if err := runtime.engine.Recover(ctx); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: recover runtime: %w", err)}
	}
	return nil
}

func shutdownServer(runtime *serverRuntime, st store.Store, srv *server.Server) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
	defer cancel()
	var errs []error
	if srv != nil {
		if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, err)
		}
		srv.Hub().Close()
	}
	if err := runtime.engine.Stop(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
		errs = append(errs, err)
	}
	if err := runtime.collectors.Close(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
		errs = append(errs, err)
	}
	if err := st.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return &ExitError{Code: ExitRuntimeError, Err: errors.Join(errs...)}
	}
	return nil
}

type actionHandlerKey struct {
	UnitID       string
	Provider     string
	ActionType   string
	PlanRevision string
	NodeAddress  string
}

type remoteRefKey struct {
	UnitID    string
	RemoteRef string
}

type candidateQuery struct {
	UnitID       string
	Provider     string
	ActionType   string
	PlanRevision string
	NodeAddress  string
	RemoteRef    string
}

type pluginActionBridge struct {
	mu            sync.RWMutex
	hydrated      bool
	store         store.Store
	providers     *plugin.Registry
	deps          plugin.ProviderDeps
	handlers      map[actionHandlerKey]plugin.ActionHandler
	configs       map[actionHandlerKey]map[string]string
	unitHandlers  map[string][]actionHandlerKey
	signalCfgs    map[string][]byte
	unitSignals   map[string][]string
	stagedSignals map[string][]byte
	stagedUnits   map[string]*stagedUnitBinding
	remoteRefs    map[remoteRefKey]plugin.ActionHandler
	opHandlers    map[string]plugin.ActionHandler
	opUnits       map[string]string
	opOrder       []string
	opCapacity    int
}

func newPluginActionBridge() *pluginActionBridge {
	return &pluginActionBridge{
		handlers:      make(map[actionHandlerKey]plugin.ActionHandler),
		configs:       make(map[actionHandlerKey]map[string]string),
		unitHandlers:  make(map[string][]actionHandlerKey),
		signalCfgs:    make(map[string][]byte),
		unitSignals:   make(map[string][]string),
		stagedSignals: make(map[string][]byte),
		stagedUnits:   make(map[string]*stagedUnitBinding),
		remoteRefs:    make(map[remoteRefKey]plugin.ActionHandler),
		opHandlers:    make(map[string]plugin.ActionHandler),
		opUnits:       make(map[string]string),
		opCapacity:    opHandlerCapacity,
	}
}

func (b *pluginActionBridge) setStore(st store.Store) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.store = st
	b.hydrated = false
}

func (b *pluginActionBridge) setRouteRuntime(providers *plugin.Registry, deps plugin.ProviderDeps) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.providers = providers
	b.deps = deps
}

type durableActionRoute struct {
	OperationID  string            `json:"operation_id"`
	UnitID       string            `json:"unit_id,omitempty"`
	Provider     string            `json:"provider"`
	ActionType   string            `json:"action_type"`
	PlanRevision string            `json:"plan_revision,omitempty"`
	NodeAddress  string            `json:"node_address,omitempty"`
	Config       map[string]string `json:"config,omitempty"`
}

func actionRouteActorID(operationID string) string {
	sum := sha256.Sum256([]byte(operationID))
	return "op:" + hex.EncodeToString(sum[:])
}

func sanitizeDurableRouteConfig(cfg map[string]string) map[string]string {
	if len(cfg) == 0 {
		return nil
	}
	out := make(map[string]string, len(cfg))
	for key, value := range cfg {
		lower := strings.ToLower(key)
		if (strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "password")) &&
			lower != "token_ref" && !isSecretRefExpr(value) {
			continue
		}
		out[key] = value
	}
	return out
}

func (b *pluginActionBridge) persistActionRoute(ctx context.Context, operationID string, route durableActionRoute) error {
	if operationID == "" {
		return nil
	}
	b.mu.RLock()
	st := b.store
	b.mu.RUnlock()
	if st == nil {
		return nil
	}
	if route.Provider == "" || route.ActionType == "" {
		return errors.New("cli: durable action route requires provider and action type")
	}
	route.OperationID = operationID
	route.Config = sanitizeDurableRouteConfig(route.Config)
	sm, err := st.StateManager(actionRouteActorType, actionRouteActorID(operationID))
	if err != nil {
		return fmt.Errorf("cli: open durable action route %q: %w", operationID, err)
	}
	if err := sm.Set(ctx, actionRouteStateKey, route); err != nil {
		return fmt.Errorf("cli: persist durable action route %q: %w", operationID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("cli: save durable action route %q: %w", operationID, err)
	}
	return nil
}

func (b *pluginActionBridge) lookupDurableRoute(ctx context.Context, operationID string) (durableActionRoute, plugin.ActionHandler, bool, error) {
	if operationID == "" {
		return durableActionRoute{}, nil, false, nil
	}
	b.mu.RLock()
	st := b.store
	providers := b.providers
	deps := b.deps
	b.mu.RUnlock()
	if st == nil {
		return durableActionRoute{}, nil, false, nil
	}
	sm, err := st.StateManager(actionRouteActorType, actionRouteActorID(operationID))
	if err != nil {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: open durable action route %q: %w", operationID, err)
	}
	var route durableActionRoute
	err = sm.Get(ctx, actionRouteStateKey, &route)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return durableActionRoute{}, nil, false, nil
	}
	if err != nil {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: read durable action route %q: %w", operationID, err)
	}
	if route.Provider == "" || route.ActionType == "" {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: durable action route %q is incomplete", operationID)
	}
	if providers == nil {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: provider registry unavailable for durable action route %q", operationID)
	}
	provider, ok := providers.Get(route.Provider)
	if !ok {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: provider %q unavailable for durable action route %q", route.Provider, operationID)
	}
	raw, err := json.Marshal(route.Config)
	if err != nil {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: encode durable action route %q: %w", operationID, err)
	}
	handler, err := provider.NewActionHandler(route.ActionType, raw, deps)
	if err != nil {
		return durableActionRoute{}, nil, false, fmt.Errorf("cli: rebuild durable action route %q: %w", operationID, err)
	}
	return route, handler, true, nil
}

func (b *pluginActionBridge) deleteDurableRoute(ctx context.Context, operationID string) error {
	if operationID == "" {
		return nil
	}
	b.mu.RLock()
	st := b.store
	b.mu.RUnlock()
	if st == nil {
		return nil
	}
	sm, err := st.StateManager(actionRouteActorType, actionRouteActorID(operationID))
	if err != nil {
		return fmt.Errorf("cli: open durable action route %q for deletion: %w", operationID, err)
	}
	if err := sm.Remove(ctx, actionRouteStateKey); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return fmt.Errorf("cli: remove durable action route %q: %w", operationID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("cli: save durable action route %q deletion: %w", operationID, err)
	}
	return nil
}

// hydrateOperationUnits recovers operation-to-unit ownership from persisted
// reflex actor records. The actor ID carries the owning unit ID and the
// persisted reflex domain state carries the operation ID, so cold recovery does
// not need to infer ownership from opaque operation/resource text.
func (b *pluginActionBridge) hydrateOperationUnits(ctx context.Context) error {
	b.mu.RLock()
	st := b.store
	hydrated := b.hydrated
	b.mu.RUnlock()
	if st == nil || hydrated {
		return nil
	}
	actorIDs, err := st.ListActors(ctx, "reflex")
	if err != nil {
		return err
	}
	owners := make(map[string]string)
	for _, actorID := range actorIDs {
		unitID, ok := unitIDFromActorID(actorID)
		if !ok || unitID == "" {
			continue
		}
		state, err := st.StateManager("reflex", actorID)
		if err != nil {
			return err
		}
		var persisted reflexgen.PersistedReflexDomain
		err = state.Get(ctx, reflexgen.KeyReflexDomainState, &persisted)
		if errors.Is(err, actorrt.ErrStateNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if operationID := persisted.State.OperationID; operationID != "" {
			owners[operationID] = unitID
		}
	}
	b.mu.Lock()
	for operationID, unitID := range owners {
		b.opUnits[operationID] = unitID
	}
	b.hydrated = true
	b.mu.Unlock()
	return nil
}

func (b *pluginActionBridge) rememberOperationUnit(operationID, unitID string) {
	if operationID == "" || unitID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.opUnits[operationID] = unitID
}

func (b *pluginActionBridge) lookupOperationUnit(operationID string) string {
	if operationID == "" {
		return ""
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.opUnits[operationID]
}

func (b *pluginActionBridge) knownUnitIDs() map[string]struct{} {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.unitHandlers) == 0 {
		return nil
	}
	known := make(map[string]struct{}, len(b.unitHandlers))
	for unitID := range b.unitHandlers {
		if unitID != "" {
			known[unitID] = struct{}{}
		}
	}
	return known
}

func (b *pluginActionBridge) signalConfig(collectorID string) ([]byte, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if cfg, ok := b.stagedSignals[collectorID]; ok {
		return cfg, true
	}
	cfg, ok := b.signalCfgs[collectorID]
	return cfg, ok
}

type cachedSignalConfig struct {
	collectorID string
	raw         []byte
}

type cachedActionHandler struct {
	key     actionHandlerKey
	handler plugin.ActionHandler
	cfg     map[string]string
}

// stagedUnitBinding holds a candidate plan's provider bindings until the
// engine cutover commits. Live v1 bindings stay intact for rejected cutovers
// and rollback restarts.
type stagedUnitBinding struct {
	unitID       string
	signals      []cachedSignalConfig
	handlers     []cachedActionHandler
	collectorIDs []string
}

func (b *pluginActionBridge) stageUnit(binding *stagedUnitBinding) *stagedUnitBinding {
	if binding == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stagedUnits == nil {
		b.stagedUnits = make(map[string]*stagedUnitBinding)
	}
	if b.stagedSignals == nil {
		b.stagedSignals = make(map[string][]byte)
	}
	if prev := b.stagedUnits[binding.unitID]; prev != nil {
		for _, collectorID := range prev.collectorIDs {
			delete(b.stagedSignals, collectorID)
		}
	}
	collectorIDs := make([]string, 0, len(binding.signals))
	for _, signal := range binding.signals {
		b.stagedSignals[signal.collectorID] = signal.raw
		collectorIDs = append(collectorIDs, signal.collectorID)
	}
	staged := &stagedUnitBinding{
		unitID:       binding.unitID,
		signals:      slices.Clone(binding.signals),
		handlers:     slices.Clone(binding.handlers),
		collectorIDs: collectorIDs,
	}
	b.stagedUnits[binding.unitID] = staged
	return staged
}

func (b *pluginActionBridge) commitStaged(staged *stagedUnitBinding) {
	if staged == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, collectorID := range staged.collectorIDs {
		delete(b.stagedSignals, collectorID)
	}
	if b.stagedUnits[staged.unitID] == staged {
		delete(b.stagedUnits, staged.unitID)
	}
	b.replaceUnitLocked(staged.unitID, staged.signals, staged.handlers)
}

func (b *pluginActionBridge) discardStaged(staged *stagedUnitBinding) {
	if staged == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, collectorID := range staged.collectorIDs {
		delete(b.stagedSignals, collectorID)
	}
	if b.stagedUnits[staged.unitID] == staged {
		delete(b.stagedUnits, staged.unitID)
	}
}

func (b *pluginActionBridge) replaceUnitLocked(unitID string, signals []cachedSignalConfig, handlers []cachedActionHandler) {
	for _, key := range b.unitHandlers[unitID] {
		delete(b.handlers, key)
		delete(b.configs, key)
	}
	delete(b.unitHandlers, unitID)
	for _, collectorID := range b.unitSignals[unitID] {
		delete(b.signalCfgs, collectorID)
	}
	delete(b.unitSignals, unitID)
	for key := range b.remoteRefs {
		if key.UnitID == unitID {
			delete(b.remoteRefs, key)
		}
	}
	signalIDs := make([]string, 0, len(signals))
	for _, signal := range signals {
		b.signalCfgs[signal.collectorID] = signal.raw
		signalIDs = append(signalIDs, signal.collectorID)
	}
	if len(signalIDs) > 0 {
		b.unitSignals[unitID] = signalIDs
	}
	keys := make([]actionHandlerKey, 0, len(handlers))
	for _, entry := range handlers {
		key := entry.key
		key.UnitID = unitID
		b.handlers[key] = entry.handler
		b.configs[key] = entry.cfg
		keys = append(keys, key)
	}
	if len(keys) > 0 {
		b.unitHandlers[unitID] = keys
	}
}

func (b *pluginActionBridge) forgetUnit(unitID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if staged := b.stagedUnits[unitID]; staged != nil {
		for _, collectorID := range staged.collectorIDs {
			delete(b.stagedSignals, collectorID)
		}
		delete(b.stagedUnits, unitID)
	}
	for _, key := range b.unitHandlers[unitID] {
		delete(b.handlers, key)
		delete(b.configs, key)
	}
	delete(b.unitHandlers, unitID)
	for _, collectorID := range b.unitSignals[unitID] {
		delete(b.signalCfgs, collectorID)
	}
	delete(b.unitSignals, unitID)
	for key := range b.remoteRefs {
		if key.UnitID == unitID {
			delete(b.remoteRefs, key)
		}
	}
}

func (b *pluginActionBridge) lookupExact(key actionHandlerKey) (plugin.ActionHandler, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	h, ok := b.handlers[key]
	return h, ok
}

func (b *pluginActionBridge) handlerEntry(key actionHandlerKey, handler plugin.ActionHandler) cachedActionHandler {
	b.mu.RLock()
	cfg := b.configs[key]
	b.mu.RUnlock()
	return cachedActionHandler{key: key, handler: handler, cfg: cfg}
}

func (b *pluginActionBridge) rememberOperation(operationID string, handler plugin.ActionHandler) {
	if operationID == "" || handler == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.opHandlers[operationID]; !exists {
		b.opOrder = append(b.opOrder, operationID)
	}
	b.opHandlers[operationID] = handler
	for len(b.opOrder) > b.opCapacity {
		oldest := b.opOrder[0]
		b.opOrder = b.opOrder[1:]
		delete(b.opHandlers, oldest)
		delete(b.opUnits, oldest)
	}
}

func (b *pluginActionBridge) lookupOperation(operationID string) (plugin.ActionHandler, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	h, ok := b.opHandlers[operationID]
	return h, ok
}

func (b *pluginActionBridge) rememberRemoteRef(unitID, remoteRef string, handler plugin.ActionHandler) {
	if remoteRef == "" || handler == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remoteRefs[remoteRefKey{UnitID: unitID, RemoteRef: remoteRef}] = handler
}

func (b *pluginActionBridge) lookupRemoteRef(unitID, remoteRef string) (plugin.ActionHandler, bool) {
	if remoteRef == "" {
		return nil, false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if unitID != "" {
		if h, ok := b.remoteRefs[remoteRefKey{UnitID: unitID, RemoteRef: remoteRef}]; ok {
			return h, true
		}
		if h, ok := b.remoteRefs[remoteRefKey{RemoteRef: remoteRef}]; ok {
			return h, true
		}
		return nil, false
	}
	if h, ok := b.remoteRefs[remoteRefKey{RemoteRef: remoteRef}]; ok {
		return h, true
	}
	var matched plugin.ActionHandler
	count := 0
	for key, h := range b.remoteRefs {
		if key.RemoteRef != remoteRef {
			continue
		}
		matched = h
		count++
	}
	if count == 1 {
		return matched, true
	}
	return nil, false
}

// unitIDForOperation recovers the originating unit ID from an engine operation
// ID by decoding only the structural unit field of the trigger. Opaque
// resource keys and event payload text are never scanned for unit ID
// substrings, so a sibling unit whose ID appears inside an event ID cannot
// steal ownership of the operation.
func (b *pluginActionBridge) unitIDForOperation(operationID string) string {
	if operationID == "" {
		return ""
	}
	tail, ok := operationTriggerTail(operationID)
	if !ok {
		return ""
	}
	return decodeTriggerUnitID(tail, b.knownUnitIDs())
}

// unitIDForReconcile selects the persisted owning unit before falling back to
// structural trigger decoding. Persisted ownership is authoritative even when
// the opaque resource key contains trigger-like markers.
func (b *pluginActionBridge) unitIDForReconcile(ctx context.Context, operationID string) (string, error) {
	if unitID := b.lookupOperationUnit(operationID); unitID != "" {
		return unitID, nil
	}
	if err := b.hydrateOperationUnits(ctx); err != nil {
		return "", err
	}
	if unitID := b.lookupOperationUnit(operationID); unitID != "" {
		return unitID, nil
	}
	return b.unitIDForOperation(operationID), nil
}

// unitIDForExecute recovers the owning unit ID for a live action request. The
// causal resource key is the exact prefix the engine placed before the trigger
// in the operation ID, so stripping it yields an unambiguous trigger segment.
func (b *pluginActionBridge) unitIDForExecute(req plugin.ActionRequest) string {
	if req.Causal.OperationID == "" {
		return ""
	}
	tail, ok := operationTriggerTail(req.Causal.OperationID)
	if !ok {
		return ""
	}
	if key := req.Causal.ResourceKey; key != "" {
		if rest, found := strings.CutPrefix(tail, key+":"); found {
			return decodeTriggerUnitID(":"+rest, b.knownUnitIDs())
		}
	}
	return decodeTriggerUnitID(tail, b.knownUnitIDs())
}

// decodeTriggerUnitID extracts the unit ID from the structural trigger portion
// of a reflex operation tail (<key>:<triggerKey>). It considers trigger
// markers across the tail, prefers candidates whose structural unit ID belongs
// to a loaded unit, and discards a marker that is actually part of the opaque
// resource key when its remainder begins with a later trigger's unit tag.
// Supported trigger encodings produced by the engine are:
//   - signal: "signal:<unitID>:<eventID>" for collector events tagged by
//     wrapPluginPoll, or "signal:reflex.succeeded:<actorID>" for internal
//     reflex-succeeded events.
//   - gate: "gate:<pin>:gate:<actorID>:<eventID>" (or fallback
//     "gate:<pin>:gate:<actorID>:<pin>") for the outbox path, or
//     "gate:<pin>:<unitID>:<eventID>" when the trigger falls back to the
//     tagged event ID.
//   - timeout: "timeout:<actorID>:<generation>:<fireCount>".
func decodeTriggerUnitID(tail string, knownUnits map[string]struct{}) string {
	candidates := triggerCandidates(tail)
	if len(candidates) == 0 {
		return ""
	}
	if len(knownUnits) == 0 {
		return candidates[0].unitID
	}
	known := make([]triggerCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if _, ok := knownUnits[candidate.unitID]; ok {
			known = append(known, candidate)
		}
	}
	if len(known) == 0 {
		return candidates[0].unitID
	}
	filtered := make([]triggerCandidate, 0, len(known))
	for i, candidate := range known {
		if candidateIsResourceKeyMarker(candidate, known[i+1:]) {
			continue
		}
		filtered = append(filtered, candidate)
	}
	if len(filtered) > 0 {
		return filtered[0].unitID
	}
	return known[len(known)-1].unitID
}

type triggerCandidate struct {
	idx       int
	unitID    string
	eventRest string
}

func candidateIsResourceKeyMarker(candidate triggerCandidate, later []triggerCandidate) bool {
	if candidate.eventRest == "" || len(later) == 0 {
		return false
	}
	if strings.HasPrefix(candidate.eventRest, "signal:") ||
		strings.HasPrefix(candidate.eventRest, "gate:") ||
		strings.HasPrefix(candidate.eventRest, "timeout:") {
		return true
	}
	for _, next := range later {
		if next.unitID != "" && strings.HasPrefix(candidate.eventRest, next.unitID+":") {
			return true
		}
	}
	return false
}

func triggerCandidates(tail string) []triggerCandidate {
	var candidates []triggerCandidate
	for _, marker := range []string{":signal:", ":gate:", ":timeout:"} {
		for offset := 0; offset < len(tail); {
			rel := strings.Index(tail[offset:], marker)
			if rel < 0 {
				break
			}
			idx := offset + rel
			rest := tail[idx+len(marker):]
			unitID, eventRest, ok := decodeTriggerCandidate(marker, rest)
			if ok {
				candidates = append(candidates, triggerCandidate{
					idx:       idx,
					unitID:    unitID,
					eventRest: eventRest,
				})
			}
			offset = idx + 1
		}
	}
	slices.SortFunc(candidates, func(a, b triggerCandidate) int {
		return cmp.Compare(a.idx, b.idx)
	})
	return candidates
}

func decodeTriggerCandidate(marker, rest string) (unitID, eventRest string, ok bool) {
	switch marker {
	case ":timeout:":
		unitID, ok := unitIDFromActorID(rest)
		return unitID, "", ok
	case ":gate:":
		if unitID, ok := gateActorUnitID(rest); ok {
			return unitID, "", true
		}
		unitID, eventRest, ok := gateEventCandidate(rest)
		return unitID, eventRest, ok
	case ":signal:":
		if unitID, ok := reflexSucceededUnitID(rest); ok {
			return unitID, "", true
		}
		unitID, eventRest, ok := signalEventCandidate(rest)
		return unitID, eventRest, ok
	default:
		return "", "", false
	}
}

// gateActorUnitID decodes "<pin>:gate:<actorID>:<eventID>" and returns the
// unit ID carried by the encoded actor ID.
func gateActorUnitID(rest string) (string, bool) {
	pinEnd := strings.IndexByte(rest, ':')
	if pinEnd <= 0 {
		return "", false
	}
	base := rest[pinEnd+1:]
	if !strings.HasPrefix(base, "gate:") {
		return "", false
	}
	return unitIDFromActorID(base[len("gate:"):])
}

// unitIDFromActorID decodes the unit ID prefix of an engine actor ID of the
// form "<len(unitID)>:<unitID>|<len(addr)>:<addr>|<key>".
func unitIDFromActorID(actorID string) (string, bool) {
	colon := strings.IndexByte(actorID, ':')
	if colon <= 0 {
		return "", false
	}
	unitLen, err := strconv.Atoi(actorID[:colon])
	if err != nil || unitLen <= 0 {
		return "", false
	}
	rest := actorID[colon+1:]
	if len(rest) < unitLen+1 || rest[unitLen] != '|' {
		return "", false
	}
	return rest[:unitLen], true
}

// gateEventCandidate decodes the fallback gate trigger shape
// "<pin>:<unitID>:<eventID>" where the trigger base is a poller-tagged event ID.
func gateEventCandidate(rest string) (string, string, bool) {
	pinEnd := strings.IndexByte(rest, ':')
	if pinEnd <= 0 {
		return "", "", false
	}
	base := rest[pinEnd+1:]
	unitID, eventRest, found := strings.Cut(base, ":")
	if !found || unitID == "" {
		return "", "", false
	}
	return unitID, eventRest, true
}

// signalEventCandidate decodes the poller-tagged signal trigger shape
// "<unitID>:<eventID>" immediately following "signal:".
func signalEventCandidate(rest string) (string, string, bool) {
	unitID, eventRest, found := strings.Cut(rest, ":")
	if !found || unitID == "" {
		return "", "", false
	}
	return unitID, eventRest, true
}

// reflexSucceededUnitID decodes the internal reflex-succeeded signal trigger
// shape "reflex.succeeded:<actorID>".
func reflexSucceededUnitID(rest string) (string, bool) {
	const prefix = "reflex.succeeded:"
	if !strings.HasPrefix(rest, prefix) {
		return "", false
	}
	return unitIDFromActorID(rest[len(prefix):])
}

func operationTriggerTail(operationID string) (string, bool) {
	const prefix = "reflex:"
	if !strings.HasPrefix(operationID, prefix) {
		return "", false
	}
	rest := operationID[len(prefix):]
	idx := strings.Index(rest, ":reflex.")
	if idx <= 0 {
		return "", false
	}
	nodePart := rest[idx+1:]
	end := strings.IndexByte(nodePart, ':')
	if end <= 0 || end+1 >= len(nodePart) {
		return "", false
	}
	return nodePart[end+1:], true
}

func (b *pluginActionBridge) candidates(q candidateQuery) []cachedActionHandler {
	b.mu.RLock()
	defer b.mu.RUnlock()
	type rankedCandidate struct {
		key     actionHandlerKey
		handler plugin.ActionHandler
		cfg     map[string]string
		rank    int
	}
	found := make([]rankedCandidate, 0, len(b.handlers))
	for key, handler := range b.handlers {
		if key.Provider != q.Provider || key.ActionType != q.ActionType {
			continue
		}
		if q.UnitID != "" && key.UnitID != q.UnitID {
			continue
		}
		cfg := b.configs[key]
		remoteMatch := q.RemoteRef != "" && (cfg["run_id"] == q.RemoteRef || cfg["repo"] == q.RemoteRef)
		exactNode := key.PlanRevision == q.PlanRevision && key.NodeAddress == q.NodeAddress
		rank := 3
		switch {
		case exactNode && (q.RemoteRef == "" || remoteMatch):
			rank = 0
		case remoteMatch:
			rank = 1
		case exactNode:
			rank = 2
		}
		found = append(found, rankedCandidate{key: key, handler: handler, cfg: cfg, rank: rank})
	}
	slices.SortFunc(found, func(a, b rankedCandidate) int {
		if c := cmp.Compare(a.rank, b.rank); c != 0 {
			return c
		}
		if c := cmp.Compare(a.key.UnitID, b.key.UnitID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.key.PlanRevision, b.key.PlanRevision); c != 0 {
			return c
		}
		if c := cmp.Compare(a.key.NodeAddress, b.key.NodeAddress); c != 0 {
			return c
		}
		return cmp.Compare(a.key.Provider, b.key.Provider)
	})
	out := make([]cachedActionHandler, len(found))
	for i, candidate := range found {
		out[i] = cachedActionHandler{key: candidate.key, handler: candidate.handler, cfg: candidate.cfg}
	}
	return out
}

// PluginActionHarness exposes an isolated action-routing bridge so tests can
// exercise per-unit handler caching, execution, and cold Reconcile without
// booting the full daemon.
type PluginActionHarness struct {
	bridge *pluginActionBridge
	loader *planAwareUnitLoader
	runner *local.LocalActionRunner
}

// NewPluginActionHarness builds an isolated bridge and action runner wired to
// the supplied provider registry and dependencies.
func NewPluginActionHarness(providers *plugin.Registry, deps plugin.ProviderDeps) (*PluginActionHarness, error) {
	if providers == nil {
		return nil, errors.New("cli: provider registry must not be nil")
	}
	now := deps.Now
	if now == nil {
		now = time.Now
		deps.Now = now
	}
	bridge := newPluginActionBridge()
	bridge.setRouteRuntime(providers, deps)
	runner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	if err != nil {
		return nil, err
	}
	for _, name := range providers.Names() {
		provider, ok := providers.Get(name)
		if !ok {
			continue
		}
		for _, schema := range provider.Schemas() {
			if schema.Kind != lang.KindReflex {
				continue
			}
			if err := registerReflexRouter(name, schema.TypeName, runner, bridge); err != nil {
				return nil, err
			}
		}
	}
	return &PluginActionHarness{
		bridge: bridge,
		loader: &planAwareUnitLoader{
			bridge:    bridge,
			providers: providers,
			deps:      deps,
			now:       now,
		},
		runner: runner,
	}, nil
}

// CachePlan builds and caches action handlers for the compiled plan under the
// given unit ID without overwriting handlers owned by other units.
func (h *PluginActionHarness) CachePlan(unitID string, plan *lang.CompiledPlan) error {
	if plan == nil {
		return errors.New("cli: compiled plan must not be nil")
	}
	return h.loader.cachePlanHandlers(unitID, plan)
}

// Execute dispatches an action request through the isolated action runner.
func (h *PluginActionHarness) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return h.runner.Execute(ctx, req)
}

// BindOperation binds an operation ID to a provider/action route, mirroring
// Engine.Recover before cold reconciliation.
func (h *PluginActionHarness) BindOperation(operationID, provider, actionType string) error {
	return h.runner.BindOperation(operationID, provider, actionType)
}

// Reconcile routes a cold reconciliation through the isolated action runner.
func (h *PluginActionHarness) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	return h.runner.Reconcile(ctx, operationID, remoteRef)
}

// HydrateOperations loads persisted reflex actor ownership into the isolated
// bridge, mirroring server startup before Engine.Recover.
func (h *PluginActionHarness) HydrateOperations(ctx context.Context, st store.Store) error {
	h.bridge.setStore(st)
	return h.bridge.hydrateOperationUnits(ctx)
}

type pluginActionRouter struct {
	bridge     *pluginActionBridge
	provider   string
	actionType string
}

func (r *pluginActionRouter) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	originalOperationID := req.Causal.OperationID
	unitID := r.bridge.unitIDForExecute(req)
	entry, err := r.resolveExecute(req, unitID)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	r.bridge.rememberOperationUnit(originalOperationID, unitID)
	r.bridge.rememberOperation(originalOperationID, entry.handler)
	if err := r.bridge.persistActionRoute(ctx, originalOperationID, durableActionRoute{
		UnitID:       unitID,
		Provider:     entry.key.Provider,
		ActionType:   entry.key.ActionType,
		PlanRevision: entry.key.PlanRevision,
		NodeAddress:  entry.key.NodeAddress,
		Config:       entry.cfg,
	}); err != nil {
		return plugin.ActionReceipt{}, err
	}
	req.Causal.OperationID = markerSafeOperationID(originalOperationID)
	receipt, execErr := entry.handler.Execute(ctx, req)
	receipt.OperationID = originalOperationID
	if execErr == nil {
		r.bridge.rememberRemoteRef(unitID, receipt.RemoteRef, entry.handler)
		if receipt.Status == plugin.ActionStatusSucceeded || receipt.Status == plugin.ActionStatusFailed || receipt.Status == plugin.ActionStatusConflict {
			_ = r.bridge.deleteDurableRoute(ctx, originalOperationID)
		}
	}
	return receipt, execErr
}

func (r *pluginActionRouter) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	originalOperationID := operationID
	reconcileOperationID := markerSafeOperationID(originalOperationID)
	unitID, unitErr := r.bridge.unitIDForReconcile(ctx, operationID)
	run := func(handler plugin.ActionHandler, ownerUnit string, durable bool) (plugin.ActionReceipt, error) {
		receipt, err := handler.Reconcile(ctx, reconcileOperationID, remoteRef)
		receipt.OperationID = originalOperationID
		if err == nil {
			if ownerUnit == "" {
				ownerUnit = unitID
			}
			r.bridge.rememberOperation(originalOperationID, handler)
			r.bridge.rememberRemoteRef(ownerUnit, receipt.RemoteRef, handler)
			if receipt.Status == plugin.ActionStatusSucceeded || receipt.Status == plugin.ActionStatusFailed || receipt.Status == plugin.ActionStatusConflict {
				_ = r.bridge.deleteDurableRoute(ctx, originalOperationID)
			}
		}
		return receipt, err
	}
	if handler, ok := r.bridge.lookupOperation(operationID); ok {
		return run(handler, "", false)
	}
	if unitErr == nil {
		if key, ok := r.operationKey(operationID, unitID); ok {
			if handler, found := r.bridge.lookupExact(key); found {
				return run(handler, unitID, false)
			}
		}
	}
	if route, handler, found, routeErr := r.bridge.lookupDurableRoute(ctx, operationID); routeErr != nil {
		return plugin.ActionReceipt{}, routeErr
	} else if found {
		return run(handler, route.UnitID, true)
	}
	if unitErr != nil {
		return plugin.ActionReceipt{}, unitErr
	}
	if handler, ok := r.bridge.lookupRemoteRef(unitID, remoteRef); ok {
		return run(handler, unitID, false)
	}
	planRevision, nodeAddress, _ := parseReflexOperationID(operationID)
	candidates := r.bridge.candidates(candidateQuery{
		UnitID:       unitID,
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: planRevision,
		NodeAddress:  nodeAddress,
		RemoteRef:    remoteRef,
	})
	if len(candidates) == 0 {
		return plugin.ActionReceipt{}, local.ErrHandlerNotRegistered
	}
	var lastErr error
	for _, candidate := range candidates {
		receipt, err := run(candidate.handler, unitID, false)
		if err == nil {
			return receipt, nil
		}
		lastErr = err
	}
	return plugin.ActionReceipt{}, lastErr
}

func markerSafeOperationID(operationID string) string {
	sum := sha256.Sum256([]byte(operationID))
	return "op:" + hex.EncodeToString(sum[:])
}

func (r *pluginActionRouter) resolveExecute(req plugin.ActionRequest, unitID string) (cachedActionHandler, error) {
	nodeAddress := nodeAddressFromOperationID(req.Causal.OperationID)
	key := actionHandlerKey{
		UnitID:       unitID,
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: req.Causal.PlanRevision,
		NodeAddress:  nodeAddress,
	}
	if handler, ok := r.bridge.lookupExact(key); ok {
		return r.bridge.handlerEntry(key, handler), nil
	}
	candidates := r.bridge.candidates(candidateQuery{
		UnitID:       unitID,
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: req.Causal.PlanRevision,
		NodeAddress:  nodeAddress,
	})
	if len(candidates) == 1 {
		return candidates[0], nil
	}
	return cachedActionHandler{}, local.ErrHandlerNotRegistered
}

func (r *pluginActionRouter) operationKey(operationID, unitID string) (actionHandlerKey, bool) {
	planRevision, nodeAddress, ok := parseReflexOperationID(operationID)
	if !ok {
		return actionHandlerKey{}, false
	}
	return actionHandlerKey{
		UnitID:       unitID,
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: planRevision,
		NodeAddress:  nodeAddress,
	}, true
}

func nodeAddressFromOperationID(operationID string) string {
	_, nodeAddress, ok := parseReflexOperationID(operationID)
	if ok {
		return nodeAddress
	}
	return ""
}

func parseReflexOperationID(operationID string) (planRevision, nodeAddress string, ok bool) {
	const prefix = "reflex:"
	if !strings.HasPrefix(operationID, prefix) {
		return "", "", false
	}
	rest := operationID[len(prefix):]
	idx := strings.Index(rest, ":reflex.")
	if idx <= 0 {
		return "", "", false
	}
	planRevision = rest[:idx]
	nodePart := rest[idx+1:]
	end := strings.IndexByte(nodePart, ':')
	if end <= 0 {
		return "", "", false
	}
	return planRevision, nodePart[:end], true
}

type planAwareUnitLoader struct {
	engine    *engine.Engine
	bridge    *pluginActionBridge
	store     store.Store
	providers *plugin.Registry
	deps      plugin.ProviderDeps
	now       func() time.Time
}

var _ watch.UnitCutoverLoader = (*planAwareUnitLoader)(nil)

func (l *planAwareUnitLoader) LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error {
	if plan == nil {
		return errors.New("cli: compiled plan must not be nil")
	}
	if unitID == staticUnitID {
		if err := l.reactivateStatic(ctx); err != nil {
			return err
		}
	}
	binding, err := l.buildPlanBinding(unitID, plan, true)
	if err != nil {
		return err
	}
	staged := l.bridge.stageUnit(binding)
	defer l.bridge.discardStaged(staged)
	sanitizePlanForRuntime(plan)
	if err := l.engine.LoadUnit(ctx, unitID, sourcePath, plan); err != nil {
		return err
	}
	l.bridge.commitStaged(staged)
	return nil
}

func (l *planAwareUnitLoader) CutoverUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error {
	if plan == nil {
		return errors.New("cli: compiled plan must not be nil")
	}
	binding, err := l.buildPlanBinding(unitID, plan, false)
	if err != nil {
		return err
	}
	staged := l.bridge.stageUnit(binding)
	defer l.bridge.discardStaged(staged)
	sanitizePlanForRuntime(plan)
	_, err = l.engine.CutoverUnit(ctx, unitID, sourcePath, plan)
	if err != nil && !isCutoverCommitted(err) {
		return err
	}
	l.bridge.commitStaged(staged)
	return err
}

type cutoverCommittedError interface {
	CutoverCommitted() bool
}

func isCutoverCommitted(err error) bool {
	var committed cutoverCommittedError
	return errors.As(err, &committed) && committed.CutoverCommitted()
}

func (l *planAwareUnitLoader) UnloadUnit(ctx context.Context, unitID, reason string) error {
	err := l.engine.UnloadUnit(ctx, unitID, reason)
	l.bridge.forgetUnit(unitID)
	return err
}

func (l *planAwareUnitLoader) reactivateStatic(ctx context.Context) error {
	rec, found, err := l.store.GetUnit(ctx, staticUnitID)
	if err != nil {
		return err
	}
	if !found || rec.Status != store.UnitStatusArchived {
		return nil
	}
	rec.Status = store.UnitStatusActive
	rec.ArchivedAt = nil
	rec.RetireReason = ""
	rec.UpdatedAt = l.now().UTC().Truncate(time.Microsecond)
	return l.store.UpsertUnit(ctx, rec)
}

func (l *planAwareUnitLoader) cachePlanHandlers(unitID string, plan *lang.CompiledPlan) error {
	binding, err := l.buildPlanBinding(unitID, plan, true)
	if err != nil {
		return err
	}
	staged := l.bridge.stageUnit(binding)
	l.bridge.commitStaged(staged)
	return nil
}

func (l *planAwareUnitLoader) buildPlanBinding(unitID string, plan *lang.CompiledPlan, includeLegacy bool) (*stagedUnitBinding, error) {
	providerAttrs := providerAttributes(plan)
	signals := make([]cachedSignalConfig, 0, len(plan.Signals)*2)
	for _, signalNode := range plan.Signals {
		cfg := mergeNodeConfig(providerAttrs, signalNode)
		raw, err := json.Marshal(cfg)
		if err != nil {
			return nil, fmt.Errorf("cli: encode signal config %s: %w", signalNode.Address, err)
		}
		signals = append(signals, cachedSignalConfig{
			collectorID: engine.CutoverCollectorID(unitID, signalNode.Address, plan.PlanRevision),
			raw:         raw,
		})
		if includeLegacy {
			signals = append(signals, cachedSignalConfig{
				collectorID: engine.UnitCollectorID(unitID, signalNode.Address),
				raw:         raw,
			})
		}
	}
	handlers := make([]cachedActionHandler, 0, len(plan.Reflexes))
	for _, reflexNode := range plan.Reflexes {
		providerName := normalizeProviderName(reflexNode.Provider, reflexNode.TypeName)
		provider, ok := l.providers.Get(providerName)
		if !ok {
			return nil, fmt.Errorf("cli: provider %q not registered for reflex %s", providerName, reflexNode.Address)
		}
		cfg := mergeNodeConfig(providerAttrs, reflexNode)
		raw, err := json.Marshal(cfg)
		if err != nil {
			return nil, fmt.Errorf("cli: encode reflex config %s: %w", reflexNode.Address, err)
		}
		handler, err := provider.NewActionHandler(reflexNode.TypeName, raw, l.deps)
		if err != nil {
			return nil, fmt.Errorf("cli: create action handler %s: %w", reflexNode.Address, err)
		}
		key := actionHandlerKey{
			UnitID:       unitID,
			Provider:     providerName,
			ActionType:   reflexNode.TypeName,
			PlanRevision: plan.PlanRevision,
			NodeAddress:  reflexNode.Address,
		}
		handlers = append(handlers, cachedActionHandler{
			key:     key,
			handler: handler,
			cfg:     cfg,
		})
	}
	return &stagedUnitBinding{unitID: unitID, signals: signals, handlers: handlers}, nil
}

func providerAttributes(plan *lang.CompiledPlan) map[string]map[string]string {
	out := make(map[string]map[string]string, len(plan.Providers))
	for _, provider := range plan.Providers {
		attrs := make(map[string]string, len(provider.Attributes))
		for key, value := range provider.Attributes {
			attrs[key] = unquoteHCLString(value)
		}
		for _, name := range []string{provider.Name, provider.Address, provider.Alias} {
			if name == "" {
				continue
			}
			out[name] = attrs
			if normalized := normalizeProviderName(name, ""); normalized != "" {
				out[normalized] = attrs
			}
		}
	}
	return out
}

func mergeNodeConfig(providerAttrs map[string]map[string]string, node lang.PlanExternalNode) map[string]string {
	cfg := make(map[string]string)
	providerName := normalizeProviderName(node.Provider, node.TypeName)
	if attrs, ok := providerAttrs[providerName]; ok {
		for key, value := range attrs {
			cfg[key] = value
		}
	}
	for key, value := range node.Attrs {
		cfg[key] = unquoteHCLString(value)
	}
	return cfg
}

func providerFromTypeName(typeName string) string {
	provider, _, _ := strings.Cut(typeName, "_")
	return provider
}

func signalNameFromCollectorID(collectorID string) string {
	_, address, found := strings.Cut(collectorID, ":")
	if !found {
		address = collectorID
	}
	if idx := strings.IndexByte(address, '#'); idx >= 0 {
		address = address[:idx]
	}
	if idx := strings.LastIndex(address, "."); idx >= 0 && idx+1 < len(address) {
		return address[idx+1:]
	}
	return address
}

func normalizeProviderName(name, typeName string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(name), "provider.")
	if trimmed != "" {
		if first, _, found := strings.Cut(trimmed, "."); found && first != "" {
			return first
		}
		return trimmed
	}
	return providerFromTypeName(typeName)
}

func unquoteHCLString(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		if unquoted, err := strconv.Unquote(trimmed); err == nil {
			return unquoted
		}
	}
	return trimmed
}

func sanitizePlanForRuntime(plan *lang.CompiledPlan) {
	for i := range plan.Reflexes {
		attrs := plan.Reflexes[i].Attrs
		if len(attrs) == 0 {
			continue
		}
		cleaned := make(map[string]string, len(attrs))
		for key, value := range attrs {
			if isConfigOnlyAttr(key) || isSecretRefExpr(value) {
				continue
			}
			cleaned[key] = value
		}
		plan.Reflexes[i].Attrs = cleaned
	}
}

func isConfigOnlyAttr(name string) bool {
	switch name {
	case "base_url", "token_ref", "repo", "origin_id", "run_id":
		return true
	default:
		return false
	}
}

func isSecretRefExpr(raw string) bool {
	return strings.HasPrefix(strings.TrimSpace(raw), "secret.")
}

func registerProviderBridges(
	providers *plugin.Registry,
	collectors *local.LocalCollectorHost,
	runner *local.LocalActionRunner,
	bridge *pluginActionBridge,
	deps plugin.ProviderDeps,
) error {
	for _, name := range providers.Names() {
		provider, ok := providers.Get(name)
		if !ok {
			continue
		}
		if err := registerProviderBridgesFor(name, provider, collectors, runner, bridge, deps); err != nil {
			return err
		}
	}
	return nil
}

func registerProviderBridgesFor(
	name string,
	provider plugin.Provider,
	collectors *local.LocalCollectorHost,
	runner *local.LocalActionRunner,
	bridge *pluginActionBridge,
	deps plugin.ProviderDeps,
) error {
	for _, schema := range provider.Schemas() {
		var err error
		switch schema.Kind {
		case lang.KindSignal:
			err = registerSignalPoller(name, schema.TypeName, provider, collectors, bridge, deps)
		case lang.KindReflex:
			err = registerReflexRouter(name, schema.TypeName, runner, bridge)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func registerSignalPoller(
	name, typeName string,
	provider plugin.Provider,
	collectors *local.LocalCollectorHost,
	bridge *pluginActionBridge,
	deps plugin.ProviderDeps,
) error {
	err := collectors.RegisterPoller(name, typeName, func(spec plugin.CollectorSpec) (local.PollFunc, error) {
		collectorID := spec.ID
		if cfg, ok := bridge.signalConfig(collectorID); ok {
			spec.ConfigJSON = cfg
		}
		unitID, _, hasUnit := strings.Cut(collectorID, ":")
		if !hasUnit {
			unitID = ""
		}
		spec.ID = signalNameFromCollectorID(collectorID)
		poll, err := provider.NewPoller(spec, deps)
		if err != nil {
			return nil, err
		}
		return wrapPluginPoll(unitID, poll), nil
	})
	if err != nil {
		return fmt.Errorf("cli: register poller %s/%s: %w", name, typeName, err)
	}
	return nil
}

func wrapPluginPoll(unitID string, poll plugin.PollFunc) local.PollFunc {
	return func(ctx context.Context, cursor string) (local.PollResult, error) {
		result, err := poll(ctx, cursor)
		if err != nil {
			return local.PollResult{}, err
		}
		events := slices.Clone(result.Events)
		if unitID != "" {
			for i := range events {
				events[i].EventID = tagUnitEventID(unitID, events[i].EventID)
				if len(events[i].RootEventIDs) > 0 {
					roots := slices.Clone(events[i].RootEventIDs)
					for j := range roots {
						roots[j] = tagUnitEventID(unitID, roots[j])
					}
					events[i].RootEventIDs = roots
				}
			}
		}
		return local.PollResult{
			Events:     events,
			NextCursor: result.NextCursor,
			RetryAfter: result.RetryAfter,
		}, nil
	}
}

func tagUnitEventID(unitID, eventID string) string {
	if unitID == "" || eventID == "" {
		return eventID
	}
	prefix := unitID + ":"
	if strings.HasPrefix(eventID, prefix) {
		return eventID
	}
	return prefix + eventID
}

func registerReflexRouter(
	name, typeName string,
	runner *local.LocalActionRunner,
	bridge *pluginActionBridge,
) error {
	router := &pluginActionRouter{bridge: bridge, provider: name, actionType: typeName}
	if err := runner.RegisterHandler(name, typeName, router); err != nil {
		return fmt.Errorf("cli: register action handler %s/%s: %w", name, typeName, err)
	}
	return nil
}
