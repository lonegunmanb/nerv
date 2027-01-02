package cli

import (
	"bytes"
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
	"sync/atomic"
	"time"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/pluginhost"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/shadow"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/webui"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/typesafe"
	"github.com/spf13/cobra"
)

const (
	staticUnitID         = "static"
	opHandlerCapacity    = 1024
	shutdownBudget       = 10 * time.Second
	actionRouteActorType = "action_route"
	actionRouteStateKey  = "route"
	defaultJudgeWorkers  = 8
	defaultJudgeTimeout  = 30 * time.Second
	defaultJudgeCache    = 1024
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
	cmd.Flags().String("plugin-dir", "", "Directory containing external go-plugin provider binaries")
	cmd.Flags().String("nib-url", "", "nib control-plane base URL (enables the nib adapter)")
	cmd.Flags().String("nib-token-ref", "", "Secret reference for the nib bearer token")
	cmd.Flags().String("nib-ingress-url", "", "Ingress URL advertised to remote nib collectors")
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
	pluginDir         string
	nibURL            string
	nibTokenRef       string
	nibIngressURL     string
}

func (c serverConfig) nibEnabled() bool {
	return c.nib || strings.TrimSpace(c.nibURL) != ""
}

type serverRuntime struct {
	engine          *engine.Engine
	watchMgr        *watch.Manager
	collectors      spi.CollectorHost
	localCollectors *local.LocalCollectorHost
	pluginHost      *pluginhost.Host
	nibIngress      server.NibIngressHandler
	coalescer       *thalamus.VirtualSensorCoalescer
	blindspot       *blindspot.Reservoir
	loader          *planAwareUnitLoader
	schemas         *lang.SchemaRegistry
	judgePool       *judgepool.Pool
	shadowPool      *judgepool.Pool
	shadowRec       *shadow.Recorder
	shadowCoord     *shadowCoordinator
	retireMu        sync.RWMutex
	retireHook      func(context.Context, string, string)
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
	deps            plugin.ProviderDeps
	providers       *plugin.Registry
	schemas         *lang.SchemaRegistry
	blobs           spi.BlobStore
	collectors      spi.CollectorHost
	localCollectors *local.LocalCollectorHost
	cursors         *sensorCursorMirror
	runner          spi.ActionRunner
	localRunner     *local.LocalActionRunner
	tasks           spi.TaskRunner
	pluginHost      *pluginhost.Host
	nibAdapter      *nibadapter.Adapter
	nibIngress      server.NibIngressHandler
	bridge          *pluginActionBridge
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
	driver, dsn, err := resolveDBConfig(cmd, stateDir)
	if err != nil {
		return serverConfig{}, err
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
	pluginDir, err := cmd.Flags().GetString("plugin-dir")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	nibURL, err := cmd.Flags().GetString("nib-url")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	nibTokenRef, err := cmd.Flags().GetString("nib-token-ref")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	nibIngressURL, err := cmd.Flags().GetString("nib-ingress-url")
	if err != nil {
		return serverConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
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
		pluginDir:         strings.TrimSpace(pluginDir),
		nibURL:            strings.TrimSpace(nibURL),
		nibTokenRef:       strings.TrimSpace(nibTokenRef),
		nibIngressURL:     strings.TrimSpace(nibIngressURL),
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

	runtime, err := newServerRuntime(ctx, cfg, opts, st)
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
		Shadow:     runtime.shadowRec,
		Neurons:    runtime.engine,
		Blindspot:  runtime.blindspot,
		NibIngress: runtime.nibIngress,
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

func newServerRuntime(ctx context.Context, cfg serverConfig, opts Options, st store.Store) (*serverRuntime, error) {
	components, err := newServerComponents(ctx, cfg, opts, st)
	if err != nil {
		return nil, err
	}
	judgePool, shadowPool, err := newJudgePools(components.deps.Now)
	if err != nil {
		return nil, err
	}
	shadowRec := shadow.NewRecorder(st)

	rt := &serverRuntime{}
	var watchMgr *watch.Manager
	var loader *planAwareUnitLoader
	router := thalamus.NewHybridRouter()
	reservoir, err := blindspot.NewReservoir(st, blindspot.ReservoirConfig{Now: components.deps.Now})
	if err != nil {
		closeJudgePools(judgePool, shadowPool)
		return nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: create blindspot reservoir: %w", err)}
	}
	collectorHost, coalescer := newCoalescedCollectorHost(components, st, router, reservoir)
	eng, err := engine.NewEngine(engine.EngineConfig{
		Store:                st,
		Blobs:                components.blobs,
		Collectors:           collectorHost,
		Runner:               components.runner,
		Tasks:                components.tasks,
		ReminderPollInterval: cfg.reminderInterval,
		Now:                  components.deps.Now,
		JudgePool:            judgePool,
		EgressPolicy:         policy.EgressPolicy{},
		Router:               router,
		Blindspot:            reservoir,
		JudgeResolver: func(unitID, judgeAddr, provider, judgeType string) (engine.JudgeBinding, bool) {
			if loader == nil {
				return engine.JudgeBinding{}, false
			}
			return loader.ResolveJudge(unitID, judgeAddr, provider, judgeType)
		},
		OnUnitRetired: func(retireCtx context.Context, unitID, reason string) error {
			rt.publishRetired(retireCtx, unitID, reason)
			if unitID == staticUnitID || watchMgr == nil {
				return nil
			}
			return watchMgr.Archive(retireCtx, unitID, reason)
		},
	})
	if err != nil {
		closeJudgePools(judgePool, shadowPool)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	collectorHost.wakeUnit = eng.WakeUnit
	loader = newPlanAwareUnitLoader(st, components, eng, judgePool, shadowPool, shadowRec)
	loader.collectorHost = collectorHost
	watchMgr, err = newServerWatchManager(cfg, components, st, loader)
	if err != nil {
		closeJudgePools(judgePool, shadowPool)
		return nil, err
	}
	rt.engine = eng
	rt.watchMgr = watchMgr
	rt.collectors = components.collectors
	rt.localCollectors = components.localCollectors
	rt.pluginHost = components.pluginHost
	rt.nibIngress = components.nibIngress
	rt.coalescer = coalescer
	rt.blindspot = reservoir
	rt.loader = loader
	rt.schemas = components.schemas
	rt.judgePool = judgePool
	rt.shadowPool = shadowPool
	rt.shadowRec = shadowRec
	rt.shadowCoord = loader.shadow
	return rt, nil
}

func newCoalescedCollectorHost(
	components *serverComponents,
	st store.Store,
	router *thalamus.HybridRouter,
	reservoir *blindspot.Reservoir,
) (*configAwareCollectorHost, *thalamus.VirtualSensorCoalescer) {
	collectorHost := &configAwareCollectorHost{
		bridge:    components.bridge,
		cursors:   components.cursors,
		now:       components.deps.Now,
		store:     st,
		router:    router,
		reservoir: reservoir,
	}
	coalescer := thalamus.NewVirtualSensorCoalescer(&virtualSensorTrackingHost{
		CollectorHost: components.collectors,
		mirror:        components.cursors,
		ingress:       &physicalIngress{host: collectorHost},
	})
	collectorHost.coalescer = coalescer
	return collectorHost, coalescer
}

func closeJudgePools(judgePool, shadowPool *judgepool.Pool) {
	_ = judgePool.Close(context.Background())
	_ = shadowPool.Close(context.Background())
}

func newServerWatchManager(cfg serverConfig, components *serverComponents, st store.Store, loader *planAwareUnitLoader) (*watch.Manager, error) {
	moduleRoot := cfg.configDir
	if moduleRoot == "" {
		moduleRoot = "."
	}
	mgr, err := watch.NewManager(watch.ManagerOptions{
		RootDir:        filepath.Join(cfg.stateDir, "watches"),
		ModuleRoot:     moduleRoot,
		Units:          st,
		Registry:       components.schemas,
		Loader:         loader,
		ModuleResolver: buildValidateOptions(moduleRoot, cfg.stateDir, cfg.nibEnabled()).ModuleResolver,
		NibEnabled:     cfg.nibEnabled(),
		Now:            components.deps.Now,
	})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return mgr, nil
}

func newJudgePools(now func() time.Time) (*judgepool.Pool, *judgepool.Pool, error) {
	judgePool, err := judgepool.NewPool(judgepool.PoolConfig{
		MaxConcurrency: defaultJudgeWorkers,
		DefaultTimeout: defaultJudgeTimeout,
		CacheSize:      0,
		Now:            now,
	})
	if err != nil {
		return nil, nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: create judge pool: %w", err)}
	}
	shadowPool, err := judgepool.NewPool(judgepool.PoolConfig{
		MaxConcurrency: defaultJudgeWorkers,
		DefaultTimeout: defaultJudgeTimeout,
		CacheSize:      0,
		Now:            now,
	})
	if err != nil {
		_ = judgePool.Close(context.Background())
		return nil, nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: create shadow judge pool: %w", err)}
	}
	return judgePool, shadowPool, nil
}

func newPlanAwareUnitLoader(st store.Store, components *serverComponents, eng *engine.Engine, judgePool, shadowPool *judgepool.Pool, shadowRec *shadow.Recorder) *planAwareUnitLoader {
	loader := &planAwareUnitLoader{
		engine:       eng,
		bridge:       components.bridge,
		store:        st,
		providers:    components.providers,
		deps:         components.deps,
		now:          components.deps.Now,
		generations:  make(map[judgeGenerationKey]*judgeGeneration),
		plans:        make(map[unitPlanKey]*lang.CompiledPlan),
		planEvals:    make(map[unitPlanKey]*replay.ExprEvaluator),
		legacyRev:    make(map[string]string),
		judgePool:    judgePool,
		shadowPool:   shadowPool,
		shadowRec:    shadowRec,
		egressPolicy: policy.EgressPolicy{},
	}
	loader.shadow = newShadowCoordinator(loader, shadowPool, shadowRec, loader.now)
	if components != nil && components.bridge != nil {
		components.bridge.setPollObserver(loader.observePoll)
	}
	return loader
}

func newServerComponents(ctx context.Context, cfg serverConfig, opts Options, st store.Store) (*serverComponents, error) {
	deps, err := newServerDependencies(cfg, opts)
	if err != nil {
		return nil, err
	}
	providers := opts.Providers
	if providers == nil {
		providers = DefaultProviderRegistry()
	}
	host, err := startPluginHost(ctx, cfg, providers)
	if err != nil {
		return nil, err
	}
	schemas, err := buildSchemaRegistry(opts, providers)
	if err != nil {
		closeServerInit(nil, host)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	blobs, err := local.NewLocalCASBlobStore(filepath.Join(cfg.stateDir, "blobs"))
	if err != nil {
		closeServerInit(nil, host)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	cursors := newSensorCursorMirror(st)
	localCollectors, err := local.NewLocalCollectorHost(local.CollectorHostOptions{
		Cursors: cursors,
		Blobs:   blobs,
		Now:     deps.Now,
	})
	if err != nil {
		closeServerInit(nil, host)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	localRunner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	if err != nil {
		closeServerInit(localCollectors, host)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	bridge := newPluginActionBridge()
	bridge.setStore(st)
	bridge.setRouteRuntime(providers, deps)
	if err := registerProviderBridges(providers, localCollectors, localRunner, bridge, deps); err != nil {
		closeServerInit(localCollectors, host)
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	components := &serverComponents{
		deps:            deps,
		providers:       providers,
		schemas:         schemas,
		blobs:           blobs,
		collectors:      localCollectors,
		localCollectors: localCollectors,
		cursors:         cursors,
		runner:          localRunner,
		localRunner:     localRunner,
		tasks:           local.NewLocalTaskRunner(),
		pluginHost:      host,
		bridge:          bridge,
	}
	if err := wireNibComponents(ctx, cfg, opts, deps, st, components); err != nil {
		cleanupServerComponents(components)
		return nil, err
	}
	return components, nil
}

func startPluginHost(ctx context.Context, cfg serverConfig, providers *plugin.Registry) (*pluginhost.Host, error) {
	if cfg.pluginDir == "" {
		return nil, nil
	}
	host, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: cfg.pluginDir})
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: discover plugins in %q: %w", cfg.pluginDir, err)}
	}
	if err := host.Start(ctx); err != nil {
		_ = host.Close(context.Background())
		return nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: start plugins in %q: %w", cfg.pluginDir, err)}
	}
	if err := host.RegisterAll(providers); err != nil {
		_ = host.Close(context.Background())
		return nil, &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: register plugins: %w", err)}
	}
	return host, nil
}

func closeServerInit(localCollectors *local.LocalCollectorHost, host *pluginhost.Host) {
	if localCollectors != nil {
		_ = localCollectors.Close(context.Background())
	}
	if host != nil {
		_ = host.Close(context.Background())
	}
}

func wireNibComponents(ctx context.Context, cfg serverConfig, opts Options, deps plugin.ProviderDeps, st store.Store, components *serverComponents) error {
	if cfg.nibURL == "" {
		return nil
	}
	token, err := resolveNibToken(ctx, cfg, deps)
	if err != nil {
		return err
	}
	ingressSecrets, err := resolveIngressSecretStore(opts)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: configure nib ingress secret store: %w", err)}
	}
	if ingressSecrets == nil && strings.TrimSpace(cfg.nibIngressURL) != "" {
		return &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: --nib-ingress-url requires a shared ingress secret store (set %s)", EnvIngressSecretDir),
		}
	}
	nibCfg := nibadapter.Config{
		BaseURL:         cfg.nibURL,
		BearerToken:     token,
		IngressURL:      cfg.nibIngressURL,
		HTTPClient:      opts.HTTPClient,
		LocalCollectors: components.localCollectors,
		LocalActions:    components.localRunner,
		LocalRouteLookup: func(lookupCtx context.Context, operationID string) (string, string, bool, error) {
			route, _, found, err := components.bridge.lookupDurableRoute(lookupCtx, operationID)
			if err != nil || !found {
				return "", "", false, err
			}
			return route.Provider, route.ActionType, true, nil
		},
		Now:            deps.Now,
		EvalCacheStore: st,
		IngressSecrets: ingressSecrets,
	}
	nibAdp, err := nibadapter.New(nibCfg)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: create nib adapter: %w", err)}
	}
	components.nibAdapter = nibAdp
	components.collectors = nibAdp.CollectorHost()
	components.runner = nibAdp.ActionRunner()
	components.tasks = nibAdp.TaskRunner()
	components.blobs = nibAdp.BlobStore()
	components.nibIngress = nibIngressBridge{inner: nibAdp}
	return nil
}

func resolveNibToken(ctx context.Context, cfg serverConfig, deps plugin.ProviderDeps) (string, error) {
	if cfg.nibTokenRef == "" {
		return "", nil
	}
	if _, err := plugin.ParseSecretRef(cfg.nibTokenRef); err != nil {
		return "", &ExitError{Code: ExitUsageOrValidationError, Err: fmt.Errorf("nerv: invalid --nib-token-ref: %w", err)}
	}
	value, err := deps.Secrets.Resolve(ctx, cfg.nibTokenRef)
	if err != nil {
		return "", &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: resolve --nib-token-ref: %w", err)}
	}
	return value.Value(), nil
}

func cleanupServerComponents(components *serverComponents) {
	if components == nil {
		return
	}
	closeServerInit(components.localCollectors, components.pluginHost)
}

type nibIngressBridge struct {
	inner *nibadapter.Adapter
}

func (b nibIngressBridge) HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error {
	if b.inner == nil {
		return server.ErrNibIngressUnauthorized
	}
	err := b.inner.HandleIngressBatch(ctx, collectorID, bearerToken, events)
	if err == nil {
		return nil
	}
	if errors.Is(err, nibadapter.ErrIngressUnauthorized) {
		return server.ErrNibIngressUnauthorized
	}
	if errors.Is(err, nibadapter.ErrIngressInvalid) {
		return fmt.Errorf("%w: %w", server.ErrNibIngressInvalid, err)
	}
	return err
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
		plan, diags, compileErr := lang.CompileDir(ctx, cfg.configDir, runtime.schemas, buildValidateOptions(cfg.configDir, cfg.stateDir, cfg.nibEnabled()))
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
		appendShutdownError(&errs, srv.Shutdown(shutdownCtx))
		srv.Hub().Close()
	}
	appendShutdownError(&errs, runtime.engine.Stop(shutdownCtx))
	closeRuntimeResources(shutdownCtx, runtime, &errs)
	if err := st.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return &ExitError{Code: ExitRuntimeError, Err: errors.Join(errs...)}
	}
	return nil
}

type shutdownCloser interface {
	Close(context.Context) error
}

func appendShutdownError(errs *[]error, err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		*errs = append(*errs, err)
	}
}

func closeRuntimeResources(ctx context.Context, runtime *serverRuntime, errs *[]error) {
	if runtime.shadowCoord != nil {
		appendShutdownError(errs, runtime.shadowCoord.Close(ctx))
	}
	if runtime.judgePool != nil {
		appendShutdownError(errs, runtime.judgePool.Close(ctx))
	}
	if runtime.shadowPool != nil {
		appendShutdownError(errs, runtime.shadowPool.Close(ctx))
	}
	if runtime.coalescer != nil {
		appendShutdownError(errs, runtime.coalescer.Close(ctx))
	} else if runtime.collectors != nil {
		if closer, ok := runtime.collectors.(shutdownCloser); ok {
			appendShutdownError(errs, closer.Close(ctx))
		}
	}
	if runtime.localCollectors != nil {
		appendShutdownError(errs, runtime.localCollectors.Close(ctx))
	}
	if runtime.pluginHost != nil {
		appendShutdownError(errs, runtime.pluginHost.Close(ctx))
	}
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
	observerMu    sync.RWMutex
	pollObserver  func(unitID, collectorID string, events []protocol.EventEnvelope)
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

func (b *pluginActionBridge) setPollObserver(observer func(unitID, collectorID string, events []protocol.EventEnvelope)) {
	b.observerMu.Lock()
	b.pollObserver = observer
	b.observerMu.Unlock()
}

func (b *pluginActionBridge) pollObserverSnapshot() func(unitID, collectorID string, events []protocol.EventEnvelope) {
	b.observerMu.RLock()
	defer b.observerMu.RUnlock()
	return b.pollObserver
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
	if len(b.unitHandlers) == 0 && len(b.stagedUnits) == 0 {
		return nil
	}
	known := make(map[string]struct{}, len(b.unitHandlers)+len(b.stagedUnits))
	for unitID := range b.unitHandlers {
		if unitID != "" {
			known[unitID] = struct{}{}
		}
	}
	for unitID := range b.stagedUnits {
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

// lookupExactOrStaged resolves a handler by exact key from the live bindings
// or from a binding staged by an in-flight LoadUnit/CutoverUnit. Collectors for
// a staged plan can emit events before the loader commits the binding, so the
// exact PlanRevision-scoped key must remain resolvable during that window.
func (b *pluginActionBridge) lookupExactOrStaged(key actionHandlerKey) (cachedActionHandler, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if handler, ok := b.handlers[key]; ok {
		return cachedActionHandler{key: key, handler: handler, cfg: b.configs[key]}, true
	}
	staged := b.stagedUnits[key.UnitID]
	if staged == nil {
		return cachedActionHandler{}, false
	}
	for _, entry := range staged.handlers {
		entryKey := entry.key
		entryKey.UnitID = staged.unitID
		if entryKey == key {
			return cachedActionHandler{key: key, handler: entry.handler, cfg: entry.cfg}, true
		}
	}
	return cachedActionHandler{}, false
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
	if isSyntheticCompletionTail(tail) {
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
	decodeTail := tail
	triggerKey := tail
	if key := req.Causal.ResourceKey; key != "" {
		if rest, found := strings.CutPrefix(tail, key+":"); found {
			decodeTail = ":" + rest
			triggerKey = rest
		}
	}
	if isSyntheticCompletionTail(triggerKey) {
		return ""
	}
	return decodeTriggerUnitID(decodeTail, b.knownUnitIDs())
}

// isJudgeCompletionTrigger identifies the synthetic signal emitted by the
// engine's Speed 1 judge completion path. Its event ID embeds the hashed judge
// operation rather than a unit ID, so structural trigger decoding cannot
// recover the owning unit.
func isJudgeCompletionTrigger(triggerKey string) bool {
	return strings.HasPrefix(triggerKey, "signal:judge.completed:judge:")
}

func isSyntheticJudgeTail(tail string) bool {
	return isJudgeCompletionTrigger(tail) || strings.Contains(tail, ":signal:judge.completed:judge:")
}

func isTaskCompletionTrigger(triggerKey string) bool {
	return strings.HasPrefix(triggerKey, "signal:task.completed:task:")
}

func isSyntheticCompletionTail(tail string) bool {
	return isSyntheticJudgeTail(tail) || isTaskCompletionTrigger(tail) || strings.Contains(tail, ":signal:task.completed:task:")
}

func isSyntheticJudgeOperation(operationID string) bool {
	tail, ok := operationTriggerTail(operationID)
	return ok && isSyntheticJudgeTail(tail)
}

func isSyntheticJudgeExecute(req plugin.ActionRequest) bool {
	tail, ok := operationTriggerTail(req.Causal.OperationID)
	if !ok {
		return false
	}
	if key := req.Causal.ResourceKey; key != "" {
		if rest, found := strings.CutPrefix(tail, key+":"); found {
			return isJudgeCompletionTrigger(rest)
		}
	}
	return isSyntheticJudgeTail(tail)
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
	if isSyntheticJudgeExecute(req) {
		if owner := r.bridge.lookupOperationUnit(originalOperationID); owner != "" {
			unitID = owner
		}
	}
	entry, err := r.resolveExecute(ctx, req, unitID)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	unitID = entry.key.UnitID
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
	if isSyntheticJudgeOperation(operationID) {
		return plugin.ActionReceipt{}, local.ErrHandlerNotRegistered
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

func (r *pluginActionRouter) resolveExecute(ctx context.Context, req plugin.ActionRequest, unitID string) (cachedActionHandler, error) {
	nodeAddress := nodeAddressFromOperationID(req.Causal.OperationID)
	key := actionHandlerKey{
		UnitID:       unitID,
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: req.Causal.PlanRevision,
		NodeAddress:  nodeAddress,
	}
	if entry, ok := r.bridge.lookupExactOrStaged(key); ok {
		return entry, nil
	}
	if isSyntheticJudgeExecute(req) {
		if unitID != "" {
			return cachedActionHandler{}, local.ErrHandlerNotRegistered
		}
		return r.resolveJudgeCompletionExecute(ctx, req, nodeAddress)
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
	if len(candidates) > 1 && unitID == "" {
		if owner := r.bridge.operationUnitFromReflexState(ctx, req, candidates); owner != "" {
			for _, candidate := range candidates {
				if candidate.key.UnitID == owner {
					return candidate, nil
				}
			}
		}
	}
	return cachedActionHandler{}, local.ErrHandlerNotRegistered
}

func (r *pluginActionRouter) resolveJudgeCompletionExecute(ctx context.Context, req plugin.ActionRequest, nodeAddress string) (cachedActionHandler, error) {
	planRevision := req.Causal.PlanRevision
	if planRevision == "" {
		if parsed, _, ok := parseReflexOperationID(req.Causal.OperationID); ok {
			planRevision = parsed
		}
	}
	raw := r.bridge.candidates(candidateQuery{
		Provider:     r.provider,
		ActionType:   r.actionType,
		PlanRevision: planRevision,
		NodeAddress:  nodeAddress,
	})
	exact := make([]cachedActionHandler, 0, len(raw))
	for _, candidate := range raw {
		if candidate.key.PlanRevision == planRevision && candidate.key.NodeAddress == nodeAddress {
			exact = append(exact, candidate)
		}
	}
	if len(exact) == 0 {
		return cachedActionHandler{}, local.ErrHandlerNotRegistered
	}
	if len(exact) == 1 {
		return exact[0], nil
	}
	if owner := r.bridge.operationUnitFromReflexState(ctx, req, exact); owner != "" {
		for _, candidate := range exact {
			if candidate.key.UnitID == owner {
				return candidate, nil
			}
		}
	}
	return cachedActionHandler{}, local.ErrHandlerNotRegistered
}

// operationUnitFromReflexState disambiguates identical plans across loaded
// units by checking which unit's persisted reflex actor owns the exact engine
// operation. This keeps sibling handlers isolated even when their plan
// revisions and node addresses match.
func (b *pluginActionBridge) operationUnitFromReflexState(ctx context.Context, req plugin.ActionRequest, candidates []cachedActionHandler) string {
	operationID := req.Causal.OperationID
	planRevision, nodeAddress, ok := parseReflexOperationID(operationID)
	if !ok {
		return ""
	}
	prefix := "reflex:" + planRevision + ":" + nodeAddress + ":" + req.Causal.ResourceKey + ":"
	triggerKey, ok := strings.CutPrefix(operationID, prefix)
	if !ok || triggerKey == "" {
		return ""
	}
	b.mu.RLock()
	st := b.store
	b.mu.RUnlock()
	if st == nil {
		return ""
	}
	actorKey := req.Causal.ResourceKey + "|" + triggerKey
	owner := ""
	for _, candidate := range candidates {
		unitID := candidate.key.UnitID
		if unitID == "" {
			continue
		}
		actorID := fmt.Sprintf("%d:%s|%d:%s|%s", len(unitID), unitID, len(nodeAddress), nodeAddress, actorKey)
		sm, err := st.StateManager("reflex", actorID)
		if err != nil {
			continue
		}
		var persisted reflexgen.PersistedReflexDomain
		if err := sm.Get(ctx, reflexgen.KeyReflexDomainState, &persisted); err != nil {
			continue
		}
		if persisted.State.OperationID != operationID {
			continue
		}
		if owner != "" && owner != unitID {
			return ""
		}
		owner = unitID
	}
	return owner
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
	engine        *engine.Engine
	bridge        *pluginActionBridge
	collectorHost *configAwareCollectorHost
	store         store.Store
	providers     *plugin.Registry
	deps          plugin.ProviderDeps
	now           func() time.Time
	judgesMu      sync.RWMutex
	generations   map[judgeGenerationKey]*judgeGeneration
	plansMu       sync.RWMutex
	plans         map[unitPlanKey]*lang.CompiledPlan
	planEvals     map[unitPlanKey]*replay.ExprEvaluator
	legacyRev     map[string]string
	judgePool     *judgepool.Pool
	shadowPool    *judgepool.Pool
	shadowRec     *shadow.Recorder
	shadow        *shadowCoordinator
	egressPolicy  policy.EgressPolicy
}

type unitPlanKey struct {
	UnitID       string
	PlanRevision string
}

type judgeGenerationKey struct {
	UnitID       string
	PlanRevision string
}

type judgeGeneration struct {
	UnitID       string
	PlanRevision string
	bindings     map[string]engine.JudgeBinding
}

var _ watch.UnitCutoverLoader = (*planAwareUnitLoader)(nil)

func (l *planAwareUnitLoader) LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error {
	if plan == nil {
		return errors.New("cli: compiled plan must not be nil")
	}
	resolved, err := l.unitResolved(ctx, unitID)
	if err != nil {
		return err
	}
	if resolved {
		return nil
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
	fullPlan := clonePlanMetadata(plan)
	judgeBindings, err := l.buildJudgeBindings(unitID, fullPlan)
	if err != nil {
		return err
	}
	if err := l.storePlan(unitID, fullPlan); err != nil {
		return err
	}
	l.recordLegacyRevision(unitID, fullPlan.PlanRevision)
	l.stageJudgeGeneration(unitID, fullPlan.PlanRevision, judgeBindings)
	staged := l.bridge.stageUnit(binding)
	defer l.bridge.discardStaged(staged)
	pruneShadowJudges(plan)
	sanitizePlanForRuntime(plan)
	if err := l.engine.LoadUnit(ctx, unitID, sourcePath, plan); err != nil {
		l.discardJudgeGeneration(unitID, fullPlan.PlanRevision)
		l.discardPlan(unitID, fullPlan.PlanRevision)
		return err
	}
	l.bridge.commitStaged(staged)
	l.commitJudgeGeneration(unitID, fullPlan.PlanRevision)
	return nil
}

func (l *planAwareUnitLoader) CutoverUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error {
	if plan == nil {
		return errors.New("cli: compiled plan must not be nil")
	}
	resolved, err := l.unitResolved(ctx, unitID)
	if err != nil {
		return err
	}
	if resolved {
		return nil
	}
	binding, err := l.buildPlanBinding(unitID, plan, false)
	if err != nil {
		return err
	}
	fullPlan := clonePlanMetadata(plan)
	judgeBindings, err := l.buildJudgeBindings(unitID, fullPlan)
	if err != nil {
		return err
	}
	if err := l.storePlan(unitID, fullPlan); err != nil {
		return err
	}
	l.stageJudgeGeneration(unitID, fullPlan.PlanRevision, judgeBindings)
	staged := l.bridge.stageUnit(binding)
	defer l.bridge.discardStaged(staged)
	pruneShadowJudges(plan)
	sanitizePlanForRuntime(plan)
	_, err = l.engine.CutoverUnit(ctx, unitID, sourcePath, plan)
	if err != nil && !isCutoverCommitted(err) {
		l.discardJudgeGeneration(unitID, fullPlan.PlanRevision)
		l.discardPlan(unitID, fullPlan.PlanRevision)
		return err
	}
	l.bridge.commitStaged(staged)
	l.commitJudgeGeneration(unitID, fullPlan.PlanRevision)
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
	if l.collectorHost != nil {
		l.collectorHost.forgetUnit(unitID)
	}
	l.forgetJudgeGeneration(unitID)
	return err
}

func (l *planAwareUnitLoader) unitResolved(ctx context.Context, unitID string) (bool, error) {
	if l == nil || l.store == nil {
		return false, nil
	}
	rec, found, err := l.store.GetUnit(ctx, unitID)
	if err != nil {
		return false, err
	}
	return found && rec.Status == store.UnitStatusResolved, nil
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
	fullPlan := clonePlanMetadata(plan)
	judgeBindings, err := l.buildJudgeBindings(unitID, fullPlan)
	if err != nil {
		return err
	}
	if err := l.storePlan(unitID, fullPlan); err != nil {
		return err
	}
	l.stageJudgeGeneration(unitID, fullPlan.PlanRevision, judgeBindings)
	pruneShadowJudges(plan)
	staged := l.bridge.stageUnit(binding)
	l.bridge.commitStaged(staged)
	l.commitJudgeGeneration(unitID, fullPlan.PlanRevision)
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

type judgeBindingKey struct {
	UnitID    string
	JudgeAddr string
}

type rawJudgeBinding struct {
	node    lang.PlanExternalNode
	binding engine.JudgeBinding
}

const (
	shadowComparisonWriteTimeout  = 5 * time.Second
	shadowGenerationLookupTimeout = 2 * time.Second
	shadowPendingEventCapacity    = 1024
)

type judgeAnswerCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[string]protocol.JudgeResultEnvelope
	order    []string
}

func newJudgeAnswerCache(capacity int) *judgeAnswerCache {
	if capacity <= 0 {
		capacity = defaultJudgeCache
	}
	return &judgeAnswerCache{
		capacity: capacity,
		entries:  make(map[string]protocol.JudgeResultEnvelope),
		order:    make([]string, 0, min(capacity, defaultJudgeCache)),
	}
}

func (c *judgeAnswerCache) get(key string) (protocol.JudgeResultEnvelope, bool) {
	if c == nil {
		return protocol.JudgeResultEnvelope{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	env, ok := c.entries[key]
	return env, ok
}

func (c *judgeAnswerCache) put(key string, env protocol.JudgeResultEnvelope) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[key]; !exists {
		for len(c.order) >= c.capacity {
			oldest := c.order[0]
			c.order = c.order[1:]
			delete(c.entries, oldest)
		}
		c.order = append(c.order, key)
	}
	c.entries[key] = env.Clone()
}

type judgeCacheIdentity struct {
	UnitID       string
	JudgeAddr    string
	PlanRevision string
	Provider     string
	JudgeType    string
	Kind         spi.JudgeKind
	Model        string
	Execution    spi.ExecutionClass
	TimeoutNS    int64
	Text         string
	Criteria     string
	Options      []string
	Questions    map[string]string
}

type cliJudgeEvaluator struct {
	inner        spi.JudgeEvaluator
	unitID       string
	judgeAddr    string
	planRevision string
	cache        *judgeAnswerCache
	now          func() time.Time
	egressPolicy policy.EgressPolicy
	coordinator  *shadowCoordinator
}

func (e *cliJudgeEvaluator) Kind() string {
	if e == nil || e.inner == nil {
		return ""
	}
	return e.inner.Kind()
}

func (e *cliJudgeEvaluator) Evaluate(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	if e == nil || e.inner == nil {
		return protocol.JudgeResultEnvelope{}, errors.New("cli: judge evaluator unavailable")
	}
	sanitized, err := sanitizeJudgeRequest(e.egressPolicy, req)
	if err != nil {
		return protocol.JudgeResultEnvelope{}, err
	}
	cacheKey, keyErr := judgeAnswerCacheKey(e.unitID, e.judgeAddr, e.planRevision, sanitized)
	if keyErr == nil {
		if cached, ok := e.cache.get(cacheKey); ok {
			env := replayCachedJudgeEnvelope(sanitized, cached, e.now)
			if e.coordinator != nil {
				e.coordinator.observePrimary(e.unitID, e.planRevision, e.judgeAddr, sanitized, env)
			}
			return env, nil
		}
	}
	env, evalErr := e.inner.Evaluate(ctx, sanitized)
	if evalErr == nil && env.Outcome == protocol.JudgeOutcomeAnswered && keyErr == nil {
		e.cache.put(cacheKey, env)
	}
	if evalErr == nil && e.coordinator != nil {
		e.coordinator.observePrimary(e.unitID, e.planRevision, e.judgeAddr, sanitized, env)
	}
	return env, evalErr
}

func judgeAnswerCacheKey(unitID, judgeAddr, planRevision string, req spi.JudgeRequest) (string, error) {
	identity := judgeCacheIdentity{
		UnitID:       unitID,
		JudgeAddr:    judgeAddr,
		PlanRevision: planRevision,
		Provider:     req.Provider,
		JudgeType:    req.JudgeType,
		Kind:         req.Kind,
		Model:        req.Model,
		Execution:    req.Execution,
		TimeoutNS:    int64(req.Timeout),
		Text:         req.Text,
		Criteria:     req.Criteria,
		Options:      req.Options,
		Questions:    req.Questions,
	}
	encoded, err := json.Marshal(identity)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func replayCachedJudgeEnvelope(req spi.JudgeRequest, cached protocol.JudgeResultEnvelope, now func() time.Time) protocol.JudgeResultEnvelope {
	observedAt := time.Now
	if now != nil {
		observedAt = now
	}
	out := protocol.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     cached.Outcome,
		ObservedAt:  observedAt().UTC(),
	}
	if cached.Answer != nil {
		cloned := cached.Answer.Clone()
		out.Answer = &cloned
	}
	return out
}

func sanitizeJudgeRequest(egressPolicy policy.EgressPolicy, req spi.JudgeRequest) (spi.JudgeRequest, error) {
	redactPolicy := policy.EgressPolicy{
		MaxPayloadBytes:     1 << 30,
		ExtraRedactPatterns: slices.Clone(egressPolicy.ExtraRedactPatterns),
	}
	redact := func(payload string) (string, error) {
		decision, err := policy.EvaluateEgress(redactPolicy, policy.EgressRequest{
			DirPath:             "/",
			EffectiveVisibility: store.VisibilityPublic,
			EndpointTrust:       policy.EndpointLocal,
			Payload:             payload,
		})
		if err != nil {
			return "", err
		}
		if !decision.Allowed {
			return "", fmt.Errorf("cli: judge prompt redaction blocked: %s", decision.Reason)
		}
		return decision.RedactedPayload, nil
	}
	out := req
	var err error
	if out.Text, err = redact(req.Text); err != nil {
		return spi.JudgeRequest{}, err
	}
	if out.Criteria, err = redact(req.Criteria); err != nil {
		return spi.JudgeRequest{}, err
	}
	if req.Options != nil {
		out.Options = make([]string, len(req.Options))
		for i, option := range req.Options {
			if out.Options[i], err = redact(option); err != nil {
				return spi.JudgeRequest{}, err
			}
		}
	}
	if req.Questions != nil {
		out.Questions = make(map[string]string, len(req.Questions))
		keys := make([]string, 0, len(req.Questions))
		for key := range req.Questions {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			if out.Questions[key], err = redact(req.Questions[key]); err != nil {
				return spi.JudgeRequest{}, err
			}
		}
	}
	return out, nil
}

type shadowEventKey struct {
	UnitID       string
	PlanRevision string
	PrimaryAddr  string
	EventID      string
	ResourceKey  string
}

type shadowResourceKey struct {
	UnitID       string
	PlanRevision string
	PrimaryAddr  string
	ResourceKey  string
}

type shadowJudgeSpec struct {
	unitID        string
	planRevision  string
	primaryAddr   string
	shadowAddr    string
	request       spi.JudgeRequest
	evaluator     spi.JudgeEvaluator
	endpointTrust policy.EndpointTrust
	endpointHost  string
	seq           uint64
	authzEpoch    uint64
}

type shadowCoordinator struct {
	loader       *planAwareUnitLoader
	pool         *judgepool.Pool
	rec          *shadow.Recorder
	egressPolicy policy.EgressPolicy
	now          func() time.Time
	ctx          context.Context
	cancel       context.CancelFunc

	mu           sync.Mutex
	closed       bool
	wg           sync.WaitGroup
	pending      map[shadowEventKey][]shadowJudgeSpec
	pendingOrder []shadowEventKey
	resourceSeq  map[shadowResourceKey]uint64
}

func newShadowCoordinator(loader *planAwareUnitLoader, pool *judgepool.Pool, rec *shadow.Recorder, now func() time.Time) *shadowCoordinator {
	ctx, cancel := context.WithCancel(context.Background())
	return &shadowCoordinator{
		loader:       loader,
		pool:         pool,
		rec:          rec,
		egressPolicy: loader.egressPolicy,
		now:          now,
		ctx:          ctx,
		cancel:       cancel,
		pending:      make(map[shadowEventKey][]shadowJudgeSpec),
		resourceSeq:  make(map[shadowResourceKey]uint64),
	}
}

func (c *shadowCoordinator) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		c.cancel()
	}
	c.mu.Unlock()
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *planAwareUnitLoader) ResolveJudge(unitID, judgeAddr, provider, judgeType string) (engine.JudgeBinding, bool) {
	if l == nil || l.store == nil {
		return engine.JudgeBinding{}, false
	}
	lookupCtx, cancel := context.WithTimeout(context.Background(), shadowGenerationLookupTimeout)
	defer cancel()
	record, found, err := l.store.GetUnit(lookupCtx, unitID)
	if err != nil || !found || record.Status != store.UnitStatusActive {
		return engine.JudgeBinding{}, false
	}
	l.judgesMu.RLock()
	defer l.judgesMu.RUnlock()
	generation := l.generations[judgeGenerationKey{UnitID: unitID, PlanRevision: record.PlanRevision}]
	if generation == nil {
		return engine.JudgeBinding{}, false
	}
	binding, ok := generation.bindings[judgeAddr]
	if !ok || binding.Evaluator == nil {
		return engine.JudgeBinding{}, false
	}
	return binding, true
}

func (l *planAwareUnitLoader) storePlan(unitID string, plan *lang.CompiledPlan) error {
	if l == nil || plan == nil {
		return nil
	}
	evaluator, err := replay.NewExprEvaluator(plan)
	if err != nil {
		return fmt.Errorf("cli: compile judge expression plan %s: %w", plan.PlanRevision, err)
	}
	l.plansMu.Lock()
	defer l.plansMu.Unlock()
	if l.plans == nil {
		l.plans = make(map[unitPlanKey]*lang.CompiledPlan)
	}
	if l.planEvals == nil {
		l.planEvals = make(map[unitPlanKey]*replay.ExprEvaluator)
	}
	if l.legacyRev == nil {
		l.legacyRev = make(map[string]string)
	}
	key := unitPlanKey{UnitID: unitID, PlanRevision: plan.PlanRevision}
	l.plans[key] = plan
	l.planEvals[key] = evaluator
	return nil
}

func (l *planAwareUnitLoader) recordLegacyRevision(unitID, planRevision string) {
	if l == nil {
		return
	}
	l.plansMu.Lock()
	defer l.plansMu.Unlock()
	if l.legacyRev == nil {
		l.legacyRev = make(map[string]string)
	}
	l.legacyRev[unitID] = planRevision
}

func (l *planAwareUnitLoader) discardPlan(unitID, planRevision string) {
	if l == nil {
		return
	}
	l.plansMu.Lock()
	defer l.plansMu.Unlock()
	key := unitPlanKey{UnitID: unitID, PlanRevision: planRevision}
	delete(l.plans, key)
	delete(l.planEvals, key)
	if l.legacyRev[unitID] == planRevision {
		delete(l.legacyRev, unitID)
	}
}

func (l *planAwareUnitLoader) prunePlans(unitID, keepRevision string) {
	if l == nil {
		return
	}
	l.plansMu.Lock()
	defer l.plansMu.Unlock()
	for key := range l.plans {
		if key.UnitID == unitID && key.PlanRevision != keepRevision {
			delete(l.plans, key)
			delete(l.planEvals, key)
		}
	}
	if l.legacyRev != nil {
		l.legacyRev[unitID] = keepRevision
	}
}

func (l *planAwareUnitLoader) stageJudgeGeneration(unitID, planRevision string, bindings map[judgeBindingKey]engine.JudgeBinding) {
	if l == nil {
		return
	}
	generation := &judgeGeneration{
		UnitID:       unitID,
		PlanRevision: planRevision,
		bindings:     make(map[string]engine.JudgeBinding, len(bindings)),
	}
	for key, binding := range bindings {
		if key.UnitID == unitID {
			generation.bindings[key.JudgeAddr] = binding
		}
	}
	l.judgesMu.Lock()
	if l.generations == nil {
		l.generations = make(map[judgeGenerationKey]*judgeGeneration)
	}
	l.generations[judgeGenerationKey{UnitID: unitID, PlanRevision: planRevision}] = generation
	l.judgesMu.Unlock()
}

func (l *planAwareUnitLoader) discardJudgeGeneration(unitID, planRevision string) {
	if l == nil {
		return
	}
	l.judgesMu.Lock()
	delete(l.generations, judgeGenerationKey{UnitID: unitID, PlanRevision: planRevision})
	l.judgesMu.Unlock()
}

func (l *planAwareUnitLoader) commitJudgeGeneration(unitID, planRevision string) {
	if l == nil {
		return
	}
	l.judgesMu.Lock()
	for key := range l.generations {
		if key.UnitID == unitID && key.PlanRevision != planRevision {
			delete(l.generations, key)
		}
	}
	l.judgesMu.Unlock()
	l.prunePlans(unitID, planRevision)
}

func (l *planAwareUnitLoader) forgetJudgeGeneration(unitID string) {
	if l == nil {
		return
	}
	l.judgesMu.Lock()
	for key := range l.generations {
		if key.UnitID == unitID {
			delete(l.generations, key)
		}
	}
	l.judgesMu.Unlock()
	l.plansMu.Lock()
	for key := range l.plans {
		if key.UnitID == unitID {
			delete(l.plans, key)
			delete(l.planEvals, key)
		}
	}
	delete(l.legacyRev, unitID)
	l.plansMu.Unlock()
}

func (l *planAwareUnitLoader) generationBinding(unitID, planRevision, judgeAddr string) (engine.JudgeBinding, bool) {
	if l == nil {
		return engine.JudgeBinding{}, false
	}
	l.judgesMu.RLock()
	defer l.judgesMu.RUnlock()
	generation := l.generations[judgeGenerationKey{UnitID: unitID, PlanRevision: planRevision}]
	if generation == nil {
		return engine.JudgeBinding{}, false
	}
	binding, ok := generation.bindings[judgeAddr]
	if !ok || binding.Evaluator == nil {
		return engine.JudgeBinding{}, false
	}
	return binding, true
}

func (l *planAwareUnitLoader) isGenerationCurrent(ctx context.Context, unitID, planRevision string, authzEpoch uint64) bool {
	if l == nil {
		return false
	}
	l.judgesMu.RLock()
	_, exists := l.generations[judgeGenerationKey{UnitID: unitID, PlanRevision: planRevision}]
	l.judgesMu.RUnlock()
	if !exists {
		return false
	}
	if l.store == nil {
		return true
	}
	record, found, err := l.store.GetUnit(ctx, unitID)
	if err != nil || !found || record.Status != store.UnitStatusActive {
		return false
	}
	if record.PlanRevision != planRevision {
		return false
	}
	recordEpoch := record.AuthzEpoch
	if recordEpoch == 0 {
		recordEpoch = 1
	}
	return authzEpoch == 0 || recordEpoch == authzEpoch
}

func (l *planAwareUnitLoader) planForCollector(unitID, collectorID string) (string, *lang.CompiledPlan, *replay.ExprEvaluator, bool) {
	if l == nil {
		return "", nil, nil, false
	}
	l.plansMu.RLock()
	defer l.plansMu.RUnlock()
	if legacyRev := l.legacyRev[unitID]; legacyRev != "" {
		key := unitPlanKey{UnitID: unitID, PlanRevision: legacyRev}
		if plan := l.plans[key]; plan != nil {
			for _, signal := range plan.Signals {
				if collectorID == engine.UnitCollectorID(unitID, signal.Address) {
					return legacyRev, plan, l.planEvals[key], true
				}
			}
		}
	}
	keys := make([]unitPlanKey, 0, len(l.plans))
	for key := range l.plans {
		if key.UnitID == unitID {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b unitPlanKey) int {
		return cmp.Compare(a.PlanRevision, b.PlanRevision)
	})
	for _, key := range keys {
		plan := l.plans[key]
		if plan == nil {
			continue
		}
		for _, signal := range plan.Signals {
			if collectorID == engine.CutoverCollectorID(unitID, signal.Address, key.PlanRevision) {
				return key.PlanRevision, plan, l.planEvals[key], l.planEvals[key] != nil
			}
		}
	}
	return "", nil, nil, false
}

func (l *planAwareUnitLoader) observePoll(unitID, collectorID string, events []protocol.EventEnvelope) {
	if l == nil || l.shadow == nil {
		return
	}
	planRevision, plan, evaluator, ok := l.planForCollector(unitID, collectorID)
	if !ok || plan == nil || evaluator == nil {
		return
	}
	l.shadow.observeEvents(unitID, planRevision, plan, evaluator, events)
}

func (c *shadowCoordinator) observeEvents(unitID, planRevision string, plan *lang.CompiledPlan, evaluator *replay.ExprEvaluator, events []protocol.EventEnvelope) {
	if c == nil || plan == nil || evaluator == nil {
		return
	}
	shadowByPrimary := shadowJudgesByPrimary(plan.Judges)
	if len(shadowByPrimary) == 0 {
		return
	}
	for _, event := range events {
		if c.ctx.Err() != nil {
			return
		}
		c.observeEvent(unitID, planRevision, plan, evaluator, shadowByPrimary, event)
	}
}

func shadowJudgesByPrimary(judges []lang.PlanExternalNode) map[string][]lang.PlanExternalNode {
	out := make(map[string][]lang.PlanExternalNode)
	for _, judge := range judges {
		if judge.Shadow {
			out[judge.ShadowOf] = append(out[judge.ShadowOf], judge)
		}
	}
	return out
}

func (c *shadowCoordinator) observeEvent(unitID, planRevision string, plan *lang.CompiledPlan, evaluator *replay.ExprEvaluator, shadowByPrimary map[string][]lang.PlanExternalNode, event protocol.EventEnvelope) {
	matched, attrs := evaluateEventJudges(plan, evaluator, event)
	seqByPrimary := c.bumpPrimarySeqs(unitID, planRevision, shadowByPrimary, matched, event.ResourceKey)
	for _, shadowNode := range plan.Judges {
		if !shadowNode.Shadow || !matched[shadowNode.Address] || !matched[shadowNode.ShadowOf] {
			continue
		}
		spec, ok := c.loader.shadowSpec(unitID, planRevision, plan, shadowNode, attrs[shadowNode.Address])
		if !ok {
			continue
		}
		spec.seq = seqByPrimary[shadowNode.ShadowOf]
		c.addPending(shadowEventKey{
			UnitID:       unitID,
			PlanRevision: planRevision,
			PrimaryAddr:  shadowNode.ShadowOf,
			EventID:      event.EventID,
			ResourceKey:  event.ResourceKey,
		}, spec)
	}
}

func evaluateEventJudges(plan *lang.CompiledPlan, evaluator *replay.ExprEvaluator, event protocol.EventEnvelope) (map[string]bool, map[string]map[string]any) {
	evalCtx := replay.EvalContext{
		SelfKey:   event.ResourceKey,
		SelfEvent: buildCLIEventMap(event),
	}
	matched := make(map[string]bool, len(plan.Judges))
	attrs := make(map[string]map[string]any, len(plan.Judges))
	for _, judge := range plan.Judges {
		if !eventMatchesOnCLI(judge.OnExpr, event) {
			continue
		}
		when, err := evaluator.EvalJudgeWhen(judge.Address, evalCtx)
		if err != nil || !when {
			continue
		}
		evaluated, err := evaluator.EvalJudgeAttrs(judge.Address, evalCtx)
		if err != nil {
			continue
		}
		matched[judge.Address] = true
		attrs[judge.Address] = evaluated
	}
	return matched, attrs
}

func (c *shadowCoordinator) bumpPrimarySeqs(unitID, planRevision string, shadowByPrimary map[string][]lang.PlanExternalNode, matched map[string]bool, resourceKey string) map[string]uint64 {
	seqs := make(map[string]uint64, len(shadowByPrimary))
	for primaryAddr := range shadowByPrimary {
		if !matched[primaryAddr] {
			continue
		}
		seqs[primaryAddr] = c.bumpResourceSeq(shadowResourceKey{
			UnitID:       unitID,
			PlanRevision: planRevision,
			PrimaryAddr:  primaryAddr,
			ResourceKey:  resourceKey,
		})
	}
	return seqs
}

func (l *planAwareUnitLoader) shadowSpec(unitID, planRevision string, plan *lang.CompiledPlan, node lang.PlanExternalNode, attrs map[string]any) (shadowJudgeSpec, bool) {
	binding, ok := l.generationBinding(unitID, planRevision, node.Address)
	if !ok || binding.Evaluator == nil {
		return shadowJudgeSpec{}, false
	}
	kind := binding.Kind
	if kind == "" {
		derived, derivedOK := judgeKindFromTypeName(node.TypeName)
		if !derivedOK {
			return shadowJudgeSpec{}, false
		}
		kind = derived
	}
	execution := node.Execution
	if execution == "" {
		execution = spi.ExecutionPureNetworkIO
	}
	req := spi.JudgeRequest{
		Provider:  normalizeProviderName(node.Provider, node.TypeName),
		JudgeType: node.TypeName,
		Kind:      kind,
		Model:     judgeEffectiveModel(plan, node),
		Execution: execution,
		Timeout:   time.Duration(node.TimeoutNS),
		Text:      judgeStringAttr(attrs, "text"),
		Criteria:  judgeStringAttr(attrs, "criteria"),
		Options:   judgeStringSliceAttr(attrs["options"]),
		Questions: judgeStringMapAttr(attrs["questions"]),
	}
	return shadowJudgeSpec{
		unitID:        unitID,
		planRevision:  planRevision,
		primaryAddr:   node.ShadowOf,
		shadowAddr:    node.Address,
		request:       req,
		evaluator:     binding.Evaluator,
		endpointTrust: binding.EndpointTrust,
		endpointHost:  binding.EndpointHost,
	}, true
}

func (c *shadowCoordinator) addPending(key shadowEventKey, spec shadowJudgeSpec) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if _, exists := c.pending[key]; !exists {
		for len(c.pendingOrder) >= shadowPendingEventCapacity {
			oldest := c.pendingOrder[0]
			c.pendingOrder = c.pendingOrder[1:]
			delete(c.pending, oldest)
		}
		c.pendingOrder = append(c.pendingOrder, key)
	}
	c.pending[key] = append(c.pending[key], spec)
}

func (c *shadowCoordinator) bumpResourceSeq(key shadowResourceKey) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resourceSeq == nil {
		c.resourceSeq = make(map[shadowResourceKey]uint64)
	}
	c.resourceSeq[key]++
	return c.resourceSeq[key]
}

func (c *shadowCoordinator) currentResourceSeq(key shadowResourceKey) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resourceSeq[key]
}

func (c *shadowCoordinator) observePrimary(unitID, planRevision, primaryAddr string, req spi.JudgeRequest, env protocol.JudgeResultEnvelope) {
	if c == nil || env.Outcome == protocol.JudgeOutcomeStale {
		return
	}
	key := shadowEventKey{
		UnitID:       unitID,
		PlanRevision: planRevision,
		PrimaryAddr:  primaryAddr,
		EventID:      req.Causal.EventID,
		ResourceKey:  req.Causal.ResourceKey,
	}
	c.mu.Lock()
	specs := c.pending[key]
	delete(c.pending, key)
	closed := c.closed
	c.mu.Unlock()
	if closed || len(specs) == 0 {
		return
	}
	c.mu.Lock()
	if c.closed || c.ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.wg.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.wg.Done()
		for _, spec := range specs {
			spec.authzEpoch = req.Causal.AuthzEpoch
			c.submitShadow(spec, req, env)
		}
	}()
}

func (c *shadowCoordinator) submitShadow(spec shadowJudgeSpec, primaryReq spi.JudgeRequest, primaryEnv protocol.JudgeResultEnvelope) {
	if c == nil || c.pool == nil || spec.evaluator == nil {
		return
	}
	req := spec.request
	req.OperationID = primaryReq.OperationID + "|shadow:" + spec.shadowAddr
	req.Causal = primaryReq.Causal
	req.Causal.OperationID = req.OperationID
	spec.request = req
	initialCtx, initialCancel := context.WithTimeout(c.ctx, shadowGenerationLookupTimeout)
	initial, initialErr := c.resolveShadowEgress(initialCtx, spec.unitID, spec.endpointTrust, spec.endpointHost, req.Text)
	initialCancel()
	if initialErr != nil {
		initial = failClosedShadowEgressRequest(spec.endpointTrust, spec.endpointHost, req.Text, "/")
	}
	stale := func() bool { return c.shadowStale(spec) }
	job := judgepool.JudgeJob{
		UnitID:        spec.unitID,
		JudgeAddr:     spec.shadowAddr,
		ResourceKey:   primaryReq.Causal.ResourceKey,
		Request:       req,
		Evaluator:     spec.evaluator,
		EgressPolicy:  c.egressPolicy,
		EgressRequest: initial,
		EgressResolver: func(resolveCtx context.Context, payload string) (policy.EgressRequest, error) {
			return c.resolveShadowEgress(resolveCtx, spec.unitID, spec.endpointTrust, spec.endpointHost, payload)
		},
		StaleCheck: stale,
	}
	c.mu.Lock()
	if c.closed || c.ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.wg.Add(1)
	c.mu.Unlock()
	err := c.pool.Submit(c.ctx, job, func(shadowEnv protocol.JudgeResultEnvelope) {
		defer c.wg.Done()
		c.recordComparison(spec, primaryReq, primaryEnv, shadowEnv)
	})
	if err != nil {
		c.wg.Done()
	}
}

func (c *shadowCoordinator) shadowStale(spec shadowJudgeSpec) bool {
	if c == nil || c.ctx.Err() != nil {
		return true
	}
	if c.currentResourceSeq(shadowResourceKey{
		UnitID:       spec.unitID,
		PlanRevision: spec.planRevision,
		PrimaryAddr:  spec.primaryAddr,
		ResourceKey:  spec.request.Causal.ResourceKey,
	}) != spec.seq {
		return true
	}
	lookupCtx, cancel := context.WithTimeout(context.Background(), shadowGenerationLookupTimeout)
	defer cancel()
	return !c.loader.isGenerationCurrent(lookupCtx, spec.unitID, spec.planRevision, spec.authzEpoch)
}

func (c *shadowCoordinator) recordComparison(
	spec shadowJudgeSpec,
	primaryReq spi.JudgeRequest,
	primaryEnv protocol.JudgeResultEnvelope,
	shadowEnv protocol.JudgeResultEnvelope,
) {
	if c == nil || c.rec == nil || c.ctx.Err() != nil {
		return
	}
	if primaryEnv.Outcome == protocol.JudgeOutcomeStale || shadowEnv.Outcome == protocol.JudgeOutcomeStale {
		return
	}
	if c.shadowStale(spec) {
		return
	}
	agreed, primarySummary, shadowSummary := shadow.CompareOutcomes(primaryEnv, shadowEnv)
	now := time.Now
	if c.now != nil {
		now = c.now
	}
	writeCtx, cancel := context.WithTimeout(c.ctx, shadowComparisonWriteTimeout)
	defer cancel()
	_ = c.rec.RecordComparison(writeCtx, shadow.ShadowDiffRecord{
		UnitID:           spec.unitID,
		ShadowJudge:      spec.shadowAddr,
		PrimaryJudge:     spec.primaryAddr,
		ResourceKey:      primaryReq.Causal.ResourceKey,
		EventID:          primaryReq.Causal.EventID,
		PrimaryOutcome:   primaryEnv.Outcome,
		ShadowOutcome:    shadowEnv.Outcome,
		PrimarySummary:   primarySummary,
		ShadowSummary:    shadowSummary,
		Agreed:           agreed,
		PrimaryLatencyMS: primaryEnv.LatencyMS,
		ShadowLatencyMS:  shadowEnv.LatencyMS,
		ShadowCostUSD:    shadowEnv.CostUSD,
		ObservedAt:       now().UTC(),
	})
}

func (c *shadowCoordinator) resolveShadowEgress(
	ctx context.Context,
	unitID string,
	trust policy.EndpointTrust,
	host, payload string,
) (policy.EgressRequest, error) {
	failed := func(dirPath string, err error) (policy.EgressRequest, error) {
		if dirPath == "" {
			dirPath = "/"
		}
		return failClosedShadowEgressRequest(trust, host, payload, dirPath), err
	}
	unitRecord, normalized, err := c.shadowUnitDirectory(ctx, unitID)
	if err != nil {
		return failed(normalized, err)
	}
	dirVisibility, hasFence, anyFound, err := shadowDirectoryVisibility(ctx, c.loader.store, normalized)
	if err != nil {
		return failed(normalized, err)
	}
	if !anyFound {
		effective := unitRecord.Visibility
		if effective == "" {
			effective = store.VisibilityPublic
		}
		if !validShadowVisibility(effective) {
			return failed(normalized, fmt.Errorf("cli: invalid unit visibility %q", effective))
		}
		return policy.EgressRequest{
			DirPath:             normalized,
			EffectiveVisibility: effective,
			EndpointTrust:       trust,
			EndpointHost:        host,
			Payload:             payload,
		}, nil
	}
	effective := narrowerShadowVisibility(dirVisibility, unitRecord.Visibility)
	if !validShadowVisibility(effective) {
		return failed(normalized, fmt.Errorf("cli: invalid effective visibility %q", effective))
	}
	return policy.EgressRequest{
		DirPath:             normalized,
		EffectiveVisibility: effective,
		HasVaultFence:       hasFence,
		EndpointTrust:       trust,
		EndpointHost:        host,
		Payload:             payload,
	}, nil
}

func (c *shadowCoordinator) shadowUnitDirectory(ctx context.Context, unitID string) (store.UnitRecord, string, error) {
	if c == nil || c.loader == nil || c.loader.store == nil {
		return store.UnitRecord{}, "/", errors.New("cli: shadow egress store unavailable")
	}
	unitRecord, found, err := c.loader.store.GetUnit(ctx, unitID)
	if err != nil {
		return store.UnitRecord{}, "/", fmt.Errorf("cli: read unit %q for shadow egress: %w", unitID, err)
	}
	if !found {
		return store.UnitRecord{}, "/", fmt.Errorf("cli: unit %q not found for shadow egress", unitID)
	}
	if unitRecord.Status == store.UnitStatusArchived {
		return store.UnitRecord{}, "/", fmt.Errorf("cli: unit %q is archived", unitID)
	}
	rawDir := unitRecord.DirPath
	if strings.TrimSpace(rawDir) == "" {
		rawDir = "/"
	}
	normalized, err := store.NormalizeDirPath(rawDir)
	if err != nil {
		return store.UnitRecord{}, normalized, fmt.Errorf("cli: invalid shadow unit directory %q: %w", rawDir, err)
	}
	return unitRecord, normalized, nil
}

func shadowDirectoryVisibility(ctx context.Context, st store.Store, normalized string) (store.Visibility, bool, bool, error) {
	dirVisibility := store.VisibilityPublic
	hasFence := false
	anyFound := false
	for _, ancestor := range shadowAncestorDirs(normalized) {
		record, found, err := st.GetDirectory(ctx, ancestor)
		if err != nil {
			return dirVisibility, hasFence, anyFound, fmt.Errorf("cli: read directory %q for shadow egress: %w", ancestor, err)
		}
		if !found {
			if ancestor == "/" {
				continue
			}
			return dirVisibility, hasFence, anyFound, fmt.Errorf("cli: ancestor directory %q missing for shadow egress", ancestor)
		}
		anyFound = true
		if !validShadowVisibility(record.Visibility) {
			return dirVisibility, hasFence, anyFound, fmt.Errorf("cli: invalid visibility %q on directory %q", record.Visibility, ancestor)
		}
		dirVisibility = narrowerShadowVisibility(dirVisibility, record.Visibility)
		if record.VaultFence {
			hasFence = true
		}
	}
	return dirVisibility, hasFence, anyFound, nil
}

func shadowAncestorDirs(normalized string) []string {
	ancestors := []string{"/"}
	if normalized == "/" {
		return ancestors
	}
	current := ""
	for _, part := range strings.Split(strings.TrimPrefix(normalized, "/"), "/") {
		current += "/" + part
		ancestors = append(ancestors, current)
	}
	return ancestors
}

func failClosedShadowEgressRequest(trust policy.EndpointTrust, host, payload, dirPath string) policy.EgressRequest {
	if dirPath == "" {
		dirPath = "/"
	}
	return policy.EgressRequest{
		DirPath:             dirPath,
		EffectiveVisibility: store.Visibility("fail_closed"),
		HasVaultFence:       true,
		EndpointTrust:       trust,
		EndpointHost:        host,
		Payload:             payload,
	}
}

func clonePlanMetadata(plan *lang.CompiledPlan) *lang.CompiledPlan {
	if plan == nil {
		return nil
	}
	cloned := *plan
	if len(plan.Judges) > 0 {
		cloned.Judges = slices.Clone(plan.Judges)
	}
	return &cloned
}

func (l *planAwareUnitLoader) buildJudgeBindings(unitID string, plan *lang.CompiledPlan) (map[judgeBindingKey]engine.JudgeBinding, error) {
	out := make(map[judgeBindingKey]engine.JudgeBinding)
	if plan == nil || len(plan.Judges) == 0 {
		return out, nil
	}
	raw := make(map[string]rawJudgeBinding, len(plan.Judges))
	for _, judge := range plan.Judges {
		binding, err := l.buildRawJudgeBinding(judge, plan)
		if err != nil {
			return nil, err
		}
		raw[judge.Address] = binding
	}
	if err := validateJudgeShadows(plan, raw); err != nil {
		return nil, err
	}
	return l.wrapJudgeBindings(unitID, plan, raw), nil
}

func (l *planAwareUnitLoader) buildRawJudgeBinding(judge lang.PlanExternalNode, plan *lang.CompiledPlan) (rawJudgeBinding, error) {
	providerName := normalizeProviderName(judge.Provider, judge.TypeName)
	provider, ok := matchJudgeProvider(plan, judge)
	if !ok {
		return rawJudgeBinding{}, fmt.Errorf("cli: provider %q not found for judge %s", judge.Provider, judge.Address)
	}
	cfgJSON, err := buildJudgeConfigJSON(provider, judge)
	if err != nil {
		return rawJudgeBinding{}, fmt.Errorf("cli: encode judge config %s: %w", judge.Address, err)
	}
	evaluator, trust, host, err := l.newJudgeEvaluator(providerName, judge.Address, cfgJSON)
	if err != nil {
		return rawJudgeBinding{}, err
	}
	kind, ok := l.judgeKindFor(judge, providerName)
	if !ok {
		return rawJudgeBinding{}, fmt.Errorf("cli: unsupported judge type %q for %s", judge.TypeName, judge.Address)
	}
	return rawJudgeBinding{
		node: judge,
		binding: engine.JudgeBinding{
			Evaluator:     evaluator,
			Kind:          kind,
			EndpointTrust: trust,
			EndpointHost:  host,
		},
	}, nil
}

func (l *planAwareUnitLoader) newJudgeEvaluator(providerName, judgeAddr string, cfgJSON []byte) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	if providerName == "typesafe" {
		evaluator, trust, host, err := typesafe.NewEvaluator(cfgJSON, l.deps)
		if err != nil {
			return nil, "", "", fmt.Errorf("cli: create judge evaluator %s: %w", judgeAddr, err)
		}
		return evaluator, trust, host, nil
	}
	var (
		found      bool
		registered plugin.Provider
	)
	if l.providers != nil {
		registered, found = l.providers.Get(providerName)
	}
	judgeProvider, isJudgeProvider := registered.(plugin.JudgeProvider)
	if !found || !isJudgeProvider {
		return nil, "", "", fmt.Errorf("cli: judge %s uses unsupported provider %q", judgeAddr, providerName)
	}
	evaluator, trust, host, err := judgeProvider.NewJudgeEvaluator(cfgJSON, l.deps)
	if err != nil {
		return nil, "", "", fmt.Errorf("cli: create judge evaluator %s: %w", judgeAddr, err)
	}
	return evaluator, trust, host, nil
}

func validateJudgeShadows(plan *lang.CompiledPlan, raw map[string]rawJudgeBinding) error {
	for _, judge := range plan.Judges {
		if !judge.Shadow {
			continue
		}
		primary, ok := raw[judge.ShadowOf]
		if !ok || primary.node.Shadow {
			return fmt.Errorf("cli: shadow judge %s references missing primary %q", judge.Address, judge.ShadowOf)
		}
		if _, ok := raw[judge.Address]; !ok {
			return fmt.Errorf("cli: shadow judge %s binding missing", judge.Address)
		}
	}
	return nil
}

func (l *planAwareUnitLoader) wrapJudgeBindings(unitID string, plan *lang.CompiledPlan, raw map[string]rawJudgeBinding) map[judgeBindingKey]engine.JudgeBinding {
	out := make(map[judgeBindingKey]engine.JudgeBinding, len(plan.Judges))
	for _, judge := range plan.Judges {
		entry := raw[judge.Address]
		binding := entry.binding
		wrapped := &cliJudgeEvaluator{
			inner:        entry.binding.Evaluator,
			unitID:       unitID,
			judgeAddr:    judge.Address,
			planRevision: plan.PlanRevision,
			cache:        newJudgeAnswerCache(defaultJudgeCache),
			now:          l.now,
			egressPolicy: l.egressPolicy,
		}
		if !judge.Shadow {
			wrapped.coordinator = l.shadow
		}
		binding.Evaluator = wrapped
		out[judgeBindingKey{UnitID: unitID, JudgeAddr: judge.Address}] = binding
	}
	return out
}

func matchJudgeProvider(plan *lang.CompiledPlan, judge lang.PlanExternalNode) (lang.PlanProvider, bool) {
	if plan == nil {
		return lang.PlanProvider{}, false
	}
	providerName := normalizeProviderName(judge.Provider, judge.TypeName)
	binding := strings.TrimSpace(judge.Provider)
	for _, provider := range plan.Providers {
		if provider.Address == binding {
			return provider, true
		}
	}
	prefix := "provider." + providerName
	if binding != "" && binding != prefix {
		return lang.PlanProvider{}, false
	}
	for _, provider := range plan.Providers {
		if provider.Name == providerName && provider.Alias == "" {
			return provider, true
		}
	}
	if providerName == "typesafe" {
		return lang.PlanProvider{}, false
	}
	return lang.PlanProvider{Address: binding, Name: providerName}, true
}

func buildJudgeConfigJSON(provider lang.PlanProvider, judge lang.PlanExternalNode) ([]byte, error) {
	cfg := make(map[string]string, len(provider.Attributes)+2)
	for key, value := range provider.Attributes {
		cfg[key] = unquoteHCLString(value)
	}
	if model := strings.TrimSpace(provider.Model); model != "" {
		cfg["model"] = model
	}
	if model := strings.TrimSpace(judge.Model); model != "" {
		cfg["model"] = model
	}
	if model := staticStringAttr(judge.Attrs["model"]); model != "" {
		cfg["model"] = model
	}
	return json.Marshal(cfg)
}

func judgeEffectiveModel(plan *lang.CompiledPlan, judge lang.PlanExternalNode) string {
	if model := strings.TrimSpace(judge.Model); model != "" {
		return model
	}
	if model := staticStringAttr(judge.Attrs["model"]); model != "" {
		return model
	}
	if provider, ok := matchJudgeProvider(plan, judge); ok {
		return strings.TrimSpace(provider.Model)
	}
	return ""
}

func judgeKindFromTypeName(typeName string) (spi.JudgeKind, bool) {
	switch {
	case strings.HasSuffix(typeName, "_noul"):
		return spi.JudgeKindNoul, true
	case strings.HasSuffix(typeName, "_choice"):
		return spi.JudgeKindChoice, true
	case strings.HasSuffix(typeName, "_score"):
		return spi.JudgeKindScore, true
	default:
		return "", false
	}
}

func (l *planAwareUnitLoader) judgeKindFor(judge lang.PlanExternalNode, providerName string) (spi.JudgeKind, bool) {
	if l != nil && l.providers != nil {
		if provider, ok := l.providers.Get(providerName); ok {
			for _, schema := range provider.Schemas() {
				if schema.Kind != lang.KindJudge || schema.TypeName != judge.TypeName {
					continue
				}
				if kind, ok := judgeKindFromSchema(schema); ok {
					return kind, true
				}
				break
			}
		}
	}
	return judgeKindFromTypeName(judge.TypeName)
}

func judgeKindFromSchema(schema lang.BlockSchema) (spi.JudgeKind, bool) {
	kinds := make(map[spi.JudgeKind]struct{})
	for _, answer := range schema.OutputAnswers {
		if kind, ok := judgeKindFromAnswer(answer); ok {
			kinds[kind] = struct{}{}
		}
	}
	if schema.DynamicAnswerKind != lang.AnswerNone {
		if kind, ok := judgeKindFromAnswer(schema.DynamicAnswerKind); ok {
			kinds[kind] = struct{}{}
		}
	}
	if len(kinds) != 1 {
		return "", false
	}
	for kind := range kinds {
		return kind, true
	}
	return "", false
}

func judgeKindFromAnswer(answer lang.AnswerKind) (spi.JudgeKind, bool) {
	switch answer {
	case lang.AnswerProb:
		return spi.JudgeKindNoul, true
	case lang.AnswerClass:
		return spi.JudgeKindChoice, true
	case lang.AnswerScore:
		return spi.JudgeKindScore, true
	default:
		return "", false
	}
}

func staticStringAttr(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		return unquoteHCLString(trimmed)
	}
	return ""
}

func pruneShadowJudges(plan *lang.CompiledPlan) {
	if plan == nil || len(plan.Judges) == 0 {
		return
	}
	kept := make([]lang.PlanExternalNode, 0, len(plan.Judges))
	for _, judge := range plan.Judges {
		if judge.Shadow {
			continue
		}
		kept = append(kept, judge)
	}
	plan.Judges = kept
}

func validShadowVisibility(visibility store.Visibility) bool {
	switch visibility {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func narrowerShadowVisibility(a, b store.Visibility) store.Visibility {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	rank := func(visibility store.Visibility) int {
		switch visibility {
		case store.VisibilityPublic:
			return 1
		case store.VisibilityInternal:
			return 2
		case store.VisibilityPrivate:
			return 3
		default:
			return 4
		}
	}
	if rank(a) >= rank(b) {
		if rank(a) >= 4 {
			return store.VisibilityPrivate
		}
		return a
	}
	if rank(b) >= 4 {
		return store.VisibilityPrivate
	}
	return b
}

func buildCLIEventMap(ev protocol.EventEnvelope) map[string]any {
	eventMap := map[string]any{}
	if len(ev.Payload) > 0 {
		_ = json.Unmarshal(ev.Payload, &eventMap)
		if eventMap == nil {
			eventMap = map[string]any{}
		}
	}
	eventMap["event_id"] = ev.EventID
	eventMap["signal_type"] = ev.SignalType
	eventMap["signal_name"] = ev.SignalName
	eventMap["resource_key"] = ev.ResourceKey
	if !ev.ObservedAt.IsZero() {
		eventMap["observed_at"] = ev.ObservedAt.UTC().Format(time.RFC3339Nano)
	}
	if ev.OccurredAt != nil {
		eventMap["occurred_at"] = ev.OccurredAt.UTC().Format(time.RFC3339Nano)
	}
	return eventMap
}

func normalizeOnExprCLI(expr string) string {
	return strings.Join(strings.Fields(expr), "")
}

func eventMatchesOnCLI(expr string, ev protocol.EventEnvelope) bool {
	normalized := normalizeOnExprCLI(expr)
	if normalized == "" {
		return false
	}
	if ev.SignalType == "reflex" && normalized == normalizeOnExprCLI(ev.SignalName) {
		return true
	}
	if ev.SignalType == "judge" && normalized == normalizeOnExprCLI(ev.SignalName) {
		return true
	}
	return normalized == normalizeOnExprCLI("signal."+ev.SignalType+"."+ev.SignalName)
}

func judgeStringAttr(attrs map[string]any, name string) string {
	if attrs == nil {
		return ""
	}
	if value, ok := attrs[name].(string); ok {
		return value
	}
	return ""
}

func judgeStringSliceAttr(raw any) []string {
	switch typed := raw.(type) {
	case []string:
		return append([]string(nil), typed...)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			value, ok := item.(string)
			if !ok {
				return nil
			}
			out = append(out, value)
		}
		return out
	default:
		return nil
	}
}

func judgeStringMapAttr(raw any) map[string]string {
	switch typed := raw.(type) {
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, value := range typed {
			out[key] = value
		}
		return out
	case map[string]any:
		out := make(map[string]string, len(typed))
		for key, item := range typed {
			value, ok := item.(string)
			if !ok {
				return nil
			}
			out[key] = value
		}
		return out
	default:
		return nil
	}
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

const virtualSensorCollectorPrefix = "vs:"

const coalescedReplayBufferLimit = 256

func isVirtualSensorCollectorID(collectorID string) bool {
	return strings.HasPrefix(collectorID, virtualSensorCollectorPrefix)
}

// signalNameForVirtualSensor picks a stable provider SignalName for a coalesced
// physical collector. The shared sensor is configured by Provider + SignalType
// + execution/interval/config, so the signal type is the only unit-independent
// name available once individual unit subscriptions have been merged.
func signalNameForVirtualSensor(spec plugin.CollectorSpec) string {
	return spec.SignalType
}

type coalescedBufferedEvent struct {
	seq        uint64
	observedAt time.Time
	event      protocol.EventEnvelope
}

type coalescedSensorBuffer struct {
	mu      sync.Mutex
	nextSeq uint64
	events  []coalescedBufferedEvent
	index   map[string]struct{}
}

func (b *coalescedSensorBuffer) record(raw protocol.EventEnvelope, observedAt time.Time) {
	if b == nil || raw.EventID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.index == nil {
		b.index = make(map[string]struct{})
	}
	if _, exists := b.index[raw.EventID]; exists {
		return
	}
	for len(b.events) >= coalescedReplayBufferLimit {
		evicted := b.events[0]
		b.events = b.events[1:]
		delete(b.index, evicted.event.EventID)
	}
	b.nextSeq++
	b.events = append(b.events, coalescedBufferedEvent{seq: b.nextSeq, observedAt: observedAt, event: raw})
	b.index[raw.EventID] = struct{}{}
}

func (b *coalescedSensorBuffer) latestSeq() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nextSeq
}

func (b *coalescedSensorBuffer) snapshot() []coalescedBufferedEvent {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]coalescedBufferedEvent, len(b.events))
	copy(out, b.events)
	return out
}

// configAwareCollectorHost injects each unit's resolved provider config into
// engine collector specs before coalescing. Engine specs carry only the
// collector ID; the pluginActionBridge resolves the plan's provider attributes
// for that ID, and the coalescer then keys and forwards the canonical config.
//
// Units become visible (ACTIVE) slightly before their collectors subscribe, so
// a coalesced physical poll can consume an event in that window. Each sensor
// therefore keeps a bounded buffer of recently observed events; a subscriber
// joining the sensor replays events observed after the unit became active. This
// preserves single-stream polling without starving late subscribers.
type configAwareCollectorHost struct {
	bridge    *pluginActionBridge
	coalescer *thalamus.VirtualSensorCoalescer
	cursors   *sensorCursorMirror
	now       func() time.Time
	store     store.Store
	router    *thalamus.HybridRouter
	reservoir *blindspot.Reservoir
	wakeUnit  func(ctx context.Context, unitID, reason string) error

	mu             sync.Mutex
	buffers        map[string]*coalescedSensorBuffer
	subscriberOf   map[string]string
	sensorCount    map[string]int
	cancels        map[string]context.CancelFunc
	deliveries     map[string]*coalescedEventDelivery
	lastStop       map[string]time.Time
	lastStopSeq    map[string]uint64
	unitsBySensor  map[string]map[string]struct{}
	baselines      map[string]map[string]protocol.EventEnvelope
	baselineLoaded map[string]bool

	afterSnapshotBaseline func(sensorKey string)
}

var _ spi.CollectorHost = (*configAwareCollectorHost)(nil)

func (h *configAwareCollectorHost) sensorBuffer(key string) *coalescedSensorBuffer {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.buffers == nil {
		h.buffers = make(map[string]*coalescedSensorBuffer)
	}
	buffer := h.buffers[key]
	if buffer == nil {
		buffer = &coalescedSensorBuffer{}
		h.buffers[key] = buffer
	}
	return buffer
}

func coalescedSensorKey(spec spi.CollectorSpec) string {
	return strings.Join([]string{
		spec.Provider,
		spec.SignalType,
		string(spec.Execution),
		string(spec.Guarantee),
		spec.PollInterval.String(),
		string(canonicalSensorConfigJSON(spec.ConfigJSON)),
	}, "\x00")
}

type coalescedEventDelivery struct {
	mu              sync.Mutex
	joining         bool
	baselinePending bool
	pendingLive     []protocol.EventEnvelope
	seen            map[string]struct{}
	seenOrder       []string
	observed        map[string]struct{}
	observedOrder   []string
	stopped         atomic.Bool
	unitID          string
	collectorID     string
	label           string
	observer        func(unitID, collectorID string, events []protocol.EventEnvelope)
	sink            spi.EventSink
}

const coalescedDeliveryRetryAttempts = 60
const coalescedDeliveryDedupLimit = coalescedReplayBufferLimit * 2

var errRemoteIngressBaselinePending = errors.New("cli: remote ingress snapshot baseline join pending")

func (d *coalescedEventDelivery) stop() {
	if d != nil {
		d.stopped.Store(true)
	}
}

func (d *coalescedEventDelivery) deliver(ctx context.Context, raw protocol.EventEnvelope) error {
	remoteIngress := nibadapter.IsIngressDelivery(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stopped.Load() {
		return nil
	}
	if d.baselinePending {
		if remoteIngress {
			// A remote ingress POST must not be acknowledged while the event is
			// only queued in memory. Return a retryable sink error so the
			// worker keeps its cursor and retries the same event ID.
			return errRemoteIngressBaselinePending
		}
		d.pendingLive = append(d.pendingLive, raw)
		return nil
	}
	return d.deliverLocked(ctx, raw)
}

func (d *coalescedEventDelivery) deliverLocked(ctx context.Context, raw protocol.EventEnvelope) error {
	if d.stopped.Load() {
		return nil
	}
	if raw.EventID != "" {
		if _, dup := d.seen[raw.EventID]; dup {
			return nil
		}
	}
	ev := d.prepareEventLocked(raw)
	d.observeEventLocked(ev)
	if err := d.sink(ctx, ev); err != nil {
		return err
	}
	d.rememberSeenEventID(raw.EventID)
	return nil
}

func (d *coalescedEventDelivery) observeEventLocked(ev protocol.EventEnvelope) {
	if d.unitID == "" || d.observer == nil {
		return
	}
	if ev.EventID != "" {
		if _, seen := d.observed[ev.EventID]; seen {
			return
		}
		d.rememberObservedEventID(ev.EventID)
	}
	d.observer(d.unitID, d.collectorID, []protocol.EventEnvelope{ev})
}

func (d *coalescedEventDelivery) rememberSeenEventID(eventID string) {
	rememberBoundedEventID(&d.seen, &d.seenOrder, eventID)
}

func (d *coalescedEventDelivery) rememberObservedEventID(eventID string) {
	rememberBoundedEventID(&d.observed, &d.observedOrder, eventID)
}

func rememberBoundedEventID(ids *map[string]struct{}, order *[]string, eventID string) {
	if eventID == "" {
		return
	}
	if *ids == nil {
		*ids = make(map[string]struct{})
	}
	if _, exists := (*ids)[eventID]; exists {
		return
	}
	if len(*order) >= coalescedDeliveryDedupLimit {
		oldest := (*order)[0]
		*order = (*order)[1:]
		delete(*ids, oldest)
	}
	(*ids)[eventID] = struct{}{}
	*order = append(*order, eventID)
}

func (d *coalescedEventDelivery) deliverBaseline(ctx context.Context, events []protocol.EventEnvelope) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, raw := range events {
		if d.stopped.Load() {
			d.baselinePending = false
			d.pendingLive = nil
			return
		}
		_ = d.deliverRetryLocked(ctx, raw)
	}
	d.baselinePending = false
	pending := d.pendingLive
	d.pendingLive = nil
	for _, raw := range pending {
		if d.stopped.Load() {
			return
		}
		_ = d.deliverRetryLocked(ctx, raw)
	}
}

func (d *coalescedEventDelivery) deliverRetry(ctx context.Context, raw protocol.EventEnvelope) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deliverRetryLocked(ctx, raw)
}

func (d *coalescedEventDelivery) deliverRetryLocked(ctx context.Context, raw protocol.EventEnvelope) bool {
	backoff := 5 * time.Millisecond
	for attempt := 0; attempt < coalescedDeliveryRetryAttempts; attempt++ {
		if d.stopped.Load() {
			return false
		}
		if err := d.deliverLocked(ctx, raw); err == nil {
			return true
		}
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		if ctx != nil {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return false
			}
		} else {
			time.Sleep(backoff)
		}
		if backoff < 100*time.Millisecond {
			backoff *= 2
		}
	}
	return false
}

func (d *coalescedEventDelivery) prepareEventLocked(raw protocol.EventEnvelope) protocol.EventEnvelope {
	ev := raw
	if d.label != "" {
		ev.SignalName = d.label
	}
	if d.unitID != "" {
		if ev.EventID != "" {
			ev.EventID = tagUnitEventID(d.unitID, ev.EventID)
		}
		if len(ev.RootEventIDs) > 0 {
			roots := slices.Clone(ev.RootEventIDs)
			for i := range roots {
				roots[i] = tagUnitEventID(d.unitID, roots[i])
			}
			ev.RootEventIDs = roots
		}
	}
	return ev
}

func (d *coalescedEventDelivery) finishJoin() {
	d.mu.Lock()
	d.joining = false
	d.pendingLive = nil
	d.baselinePending = false
	d.mu.Unlock()
}

func (h *configAwareCollectorHost) resolveSignalSpec(spec spi.CollectorSpec) spi.CollectorSpec {
	if len(bytes.TrimSpace(spec.ConfigJSON)) == 0 && h.bridge != nil {
		if cfg, ok := h.bridge.signalConfig(spec.ID); ok {
			spec.ConfigJSON = append([]byte(nil), cfg...)
		}
	}
	return spec
}

func (h *configAwareCollectorHost) replayAnchor(ctx context.Context, unitID, collectorID string, freshSubscriber bool) (time.Time, uint64, bool, bool) {
	collectorKey := logicalSignalKey(collectorID)
	if freshSubscriber {
		h.clearStopTime(collectorKey)
		since, ok := h.readUnitUpdatedAt(ctx, unitID)
		return since, 0, false, ok
	}
	since, stopSeq, hasStopSeq, ok := h.takeStopTime(collectorKey)
	return since, stopSeq, hasStopSeq, ok
}

func (h *configAwareCollectorHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if h == nil || h.coalescer == nil {
		return errors.New("cli: virtual sensor coalescer unavailable")
	}
	spec = h.resolveSignalSpec(spec)
	collectorID := spec.ID
	unitID, _, _ := strings.Cut(collectorID, ":")
	sensorKey := coalescedSensorKey(spec)
	buffer := h.sensorBuffer(sensorKey)
	if h.cursors != nil {
		h.cursors.attachAndHoldLogical(sensorKey, collectorID)
	}
	nowFn := h.now
	if nowFn == nil {
		nowFn = time.Now
	}
	delivery := h.newDelivery(unitID, collectorID, sink)
	if spec.Guarantee == spi.DeliveryStateSnapshot {
		delivery.baselinePending = true
	}
	pending, hasPending, err := h.loadUsablePendingCatchup(ctx, collectorID)
	if err != nil {
		h.abortJoin(collectorID, delivery)
		return fmt.Errorf("cli: load pending catch-up for %q: %w", collectorID, err)
	}
	h.mu.Lock()
	if h.deliveries == nil {
		h.deliveries = make(map[string]*coalescedEventDelivery)
	}
	h.deliveries[collectorID] = delivery
	h.mu.Unlock()
	joinAt := nowFn().UTC()
	if err := h.coalescer.Start(ctx, spec, delivery.deliver); err != nil {
		h.abortJoin(collectorID, delivery)
		return err
	}
	// The queueing sink is installed before the baseline is captured so a
	// concurrent snapshot update cannot fall between the baseline copy and
	// subscription registration. Updates arriving after this point are queued
	// in pendingLive and delivered after the baseline, with duplicate event IDs
	// collapsed by the delivery's bounded dedup window.
	var baselineEvents []protocol.EventEnvelope
	if spec.Guarantee == spi.DeliveryStateSnapshot {
		baselineEvents = h.snapshotBaselineEvents(ctx, sensorKey)
		if h.afterSnapshotBaseline != nil {
			h.afterSnapshotBaseline(sensorKey)
		}
	}
	// Fresh units may miss an event polled between activation and collector
	// subscription. A cutover incarnation resumes from the cursor copied from
	// its predecessor, so it only replays events that arrived after the old
	// subscription stopped. Snapshot subscribers with a full baseline already
	// receive current state and do not need incremental catch-up.
	pending, hasPending, err = h.preparePendingCatchup(ctx, spec, collectorID, unitID, sensorKey, buffer, joinAt, baselineEvents, pending, hasPending)
	if err != nil {
		_ = h.coalescer.Stop(ctx, collectorID)
		h.abortJoin(collectorID, delivery)
		return fmt.Errorf("cli: persist pending catch-up for %q: %w", collectorID, err)
	}
	h.registerSubscriber(collectorID, spec)
	h.registerUnitSensor(unitID, sensorKey)
	if !hasPending {
		if h.cursors != nil {
			h.cursors.releaseLogical(ctx, collectorID)
		}
		h.startBaselineOrFinish(spec, unitID, collectorID, baselineEvents, delivery)
		return nil
	}
	h.startPendingJoin(spec, collectorID, pending, baselineEvents, delivery)
	return nil
}

func (h *configAwareCollectorHost) newDelivery(unitID, collectorID string, sink spi.EventSink) *coalescedEventDelivery {
	return &coalescedEventDelivery{
		joining:     true,
		seen:        make(map[string]struct{}),
		observed:    make(map[string]struct{}),
		unitID:      unitID,
		collectorID: collectorID,
		label:       signalNameFromCollectorID(collectorID),
		observer:    h.bridge.pollObserverSnapshot(),
		sink:        sink,
	}
}

func (h *configAwareCollectorHost) abortJoin(collectorID string, delivery *coalescedEventDelivery) {
	h.mu.Lock()
	delete(h.deliveries, collectorID)
	h.mu.Unlock()
	if h.cursors != nil {
		h.cursors.detachLogical(collectorID)
	}
	delivery.stop()
	go delivery.finishJoin()
}

func (h *configAwareCollectorHost) loadUsablePendingCatchup(ctx context.Context, collectorID string) (pendingCatchupRecord, bool, error) {
	pending, hasPending, err := h.loadPendingCatchup(ctx, collectorID)
	if err != nil || !hasPending {
		return pending, hasPending, err
	}
	if len(pending.Events) == 0 {
		_ = h.deletePendingCatchup(ctx, collectorID)
		return pendingCatchupRecord{}, false, nil
	}
	if h.cursors != nil {
		if logical, found, err := h.cursors.LoadCursor(ctx, collectorID); err == nil && found && logical == pending.TargetCursor {
			_ = h.deletePendingCatchup(ctx, collectorID)
			return pendingCatchupRecord{}, false, nil
		}
	}
	return pending, true, nil
}

func (h *configAwareCollectorHost) preparePendingCatchup(
	ctx context.Context,
	spec spi.CollectorSpec,
	collectorID, unitID, sensorKey string,
	buffer *coalescedSensorBuffer,
	joinAt time.Time,
	baselineEvents []protocol.EventEnvelope,
	pending pendingCatchupRecord,
	hasPending bool,
) (pendingCatchupRecord, bool, error) {
	if unitID == "" || (spec.Guarantee == spi.DeliveryStateSnapshot && len(baselineEvents) > 0) {
		return pending, hasPending, nil
	}
	freshSubscriber := !strings.Contains(collectorID, "#")
	since, stopSeq, hasStopSeq, hasSince := h.replayAnchor(ctx, unitID, collectorID, freshSubscriber)
	catchup := h.catchupEvents(buffer, joinAt, since, stopSeq, hasStopSeq, hasSince, freshSubscriber)
	if len(catchup) == 0 {
		return pending, hasPending, nil
	}
	merged, changed := mergePendingEvents(pending.Events, catchup)
	if hasPending && !changed {
		return pending, hasPending, nil
	}
	pending = pendingCatchupRecord{TargetCursor: h.physicalCursor(ctx, sensorKey), Events: merged}
	if err := h.savePendingCatchup(ctx, collectorID, pending); err != nil {
		return pendingCatchupRecord{}, false, err
	}
	return pending, true, nil
}

func (h *configAwareCollectorHost) startBaselineOrFinish(spec spi.CollectorSpec, unitID, collectorID string, baselineEvents []protocol.EventEnvelope, delivery *coalescedEventDelivery) {
	if spec.Guarantee != spi.DeliveryStateSnapshot || unitID == "" {
		// A live event may already be inside the engine sink waiting for
		// cutover admission while holding the delivery lock. Never block
		// Start (and therefore admission publication) on that lock.
		go delivery.finishJoin()
		return
	}
	replayCtx, cancelReplay := context.WithCancel(context.Background())
	h.storeCancel(collectorID, cancelReplay)
	go func() {
		defer delivery.finishJoin()
		delivery.deliverBaseline(replayCtx, baselineEvents)
	}()
}

func (h *configAwareCollectorHost) startPendingJoin(spec spi.CollectorSpec, collectorID string, pending pendingCatchupRecord, baselineEvents []protocol.EventEnvelope, delivery *coalescedEventDelivery) {
	replayCtx, cancelReplay := context.WithCancel(context.Background())
	h.storeCancel(collectorID, cancelReplay)
	go func() {
		defer delivery.finishJoin()
		if !h.deliverPendingCatchup(replayCtx, collectorID, pending, delivery) {
			return
		}
		if spec.Guarantee == spi.DeliveryStateSnapshot {
			delivery.deliverBaseline(replayCtx, baselineEvents)
		}
	}()
}

const (
	pendingCatchupActorType = "cli_pending_catchup"
	pendingCatchupStateKey  = "pending"
)

// pendingCatchupRecord persists catch-up events for a joining logical
// subscriber together with the checkpoint they cover. The logical cursor is
// published only after the subscriber's sink acknowledges every event, so a
// shutdown or persistent sink failure can never strand an unacknowledged event
// behind an already advanced durable cursor.
type pendingCatchupRecord struct {
	TargetCursor string                   `json:"target_cursor"`
	Events       []protocol.EventEnvelope `json:"events"`
}

func pendingCatchupActorID(collectorID string) string {
	sum := sha256.Sum256([]byte(collectorID))
	return "collector:" + hex.EncodeToString(sum[:16])
}

func (h *configAwareCollectorHost) savePendingCatchup(ctx context.Context, collectorID string, rec pendingCatchupRecord) error {
	if h == nil || h.store == nil || collectorID == "" {
		return nil
	}
	sm, err := h.store.StateManager(pendingCatchupActorType, pendingCatchupActorID(collectorID))
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, pendingCatchupStateKey, rec); err != nil {
		return err
	}
	return sm.Save(ctx)
}

func (h *configAwareCollectorHost) loadPendingCatchup(ctx context.Context, collectorID string) (pendingCatchupRecord, bool, error) {
	if h == nil || h.store == nil || collectorID == "" {
		return pendingCatchupRecord{}, false, nil
	}
	sm, err := h.store.StateManager(pendingCatchupActorType, pendingCatchupActorID(collectorID))
	if err != nil {
		return pendingCatchupRecord{}, false, err
	}
	var rec pendingCatchupRecord
	if err := sm.Get(ctx, pendingCatchupStateKey, &rec); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return pendingCatchupRecord{}, false, nil
		}
		return pendingCatchupRecord{}, false, err
	}
	return rec, true, nil
}

func (h *configAwareCollectorHost) deletePendingCatchup(ctx context.Context, collectorID string) error {
	if h == nil || h.store == nil || collectorID == "" {
		return nil
	}
	sm, err := h.store.StateManager(pendingCatchupActorType, pendingCatchupActorID(collectorID))
	if err != nil {
		return err
	}
	if err := sm.Remove(ctx, pendingCatchupStateKey); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return err
	}
	return sm.Save(ctx)
}

func (h *configAwareCollectorHost) deliverPendingCatchup(ctx context.Context, collectorID string, pending pendingCatchupRecord, delivery *coalescedEventDelivery) bool {
	for len(pending.Events) > 0 {
		ev := pending.Events[0]
		if !delivery.deliverRetry(ctx, ev) {
			return false
		}
		pending.Events = pending.Events[1:]
		if len(pending.Events) > 0 {
			_ = h.savePendingCatchup(ctx, collectorID, pending)
		}
	}
	finalizeCtx := context.WithoutCancel(ctx)
	if h.cursors != nil {
		h.cursors.publishLogicalAndRelease(finalizeCtx, collectorID, pending.TargetCursor)
	}
	_ = h.deletePendingCatchup(finalizeCtx, collectorID)
	return true
}

func mergePendingEvents(existing, added []protocol.EventEnvelope) ([]protocol.EventEnvelope, bool) {
	if len(added) == 0 {
		return existing, false
	}
	seen := make(map[string]struct{}, len(existing)+len(added))
	for _, ev := range existing {
		if ev.EventID != "" {
			seen[ev.EventID] = struct{}{}
		}
	}
	merged := slices.Clone(existing)
	changed := false
	for _, ev := range added {
		if ev.EventID != "" {
			if _, dup := seen[ev.EventID]; dup {
				continue
			}
			seen[ev.EventID] = struct{}{}
		}
		merged = append(merged, ev)
		changed = true
	}
	return merged, changed
}

func (h *configAwareCollectorHost) physicalCursor(ctx context.Context, sensorKey string) string {
	if h == nil || h.cursors == nil {
		return ""
	}
	return h.cursors.physicalCursor(ctx, sensorKey)
}

func (h *configAwareCollectorHost) clearStopTime(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.lastStop, key)
	delete(h.lastStopSeq, key)
}

func (h *configAwareCollectorHost) takeStopTime(key string) (time.Time, uint64, bool, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at, ok := h.lastStop[key]
	if ok {
		delete(h.lastStop, key)
	}
	stopSeq, hasStopSeq := h.lastStopSeq[key]
	if hasStopSeq {
		delete(h.lastStopSeq, key)
	}
	return at, stopSeq, hasStopSeq, ok && !at.IsZero()
}

func (h *configAwareCollectorHost) storeCancel(collectorID string, cancel context.CancelFunc) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cancels == nil {
		h.cancels = make(map[string]context.CancelFunc)
	}
	h.cancels[collectorID] = cancel
}

func (h *configAwareCollectorHost) registerSubscriber(collectorID string, spec spi.CollectorSpec) {
	key := coalescedSensorKey(spec)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subscriberOf == nil {
		h.subscriberOf = make(map[string]string)
	}
	if h.sensorCount == nil {
		h.sensorCount = make(map[string]int)
	}
	if _, exists := h.subscriberOf[collectorID]; !exists {
		h.sensorCount[key]++
	}
	h.subscriberOf[collectorID] = key
}

func (h *configAwareCollectorHost) readUnitUpdatedAt(ctx context.Context, unitID string) (time.Time, bool) {
	if h == nil || h.bridge == nil || unitID == "" {
		return time.Time{}, false
	}
	h.bridge.mu.RLock()
	st := h.bridge.store
	h.bridge.mu.RUnlock()
	if st == nil {
		return time.Time{}, false
	}
	record, found, err := st.GetUnit(ctx, unitID)
	if err != nil || !found || record.UpdatedAt.IsZero() {
		return time.Time{}, false
	}
	return record.UpdatedAt, true
}

func (h *configAwareCollectorHost) catchupEvents(buffer *coalescedSensorBuffer, joinAt, since time.Time, stopSeq uint64, hasStopSeq, hasSince, includeColdStart bool) []protocol.EventEnvelope {
	var out []protocol.EventEnvelope
	for _, rec := range buffer.snapshot() {
		occurredAt := rec.observedAt
		if rec.event.OccurredAt != nil && !rec.event.OccurredAt.IsZero() {
			occurredAt = *rec.event.OccurredAt
		}
		coldStartVisible := includeColdStart && !occurredAt.Before(joinAt)
		var observedAfterActivation bool
		if hasStopSeq {
			observedAfterActivation = rec.seq > stopSeq
		} else {
			observedAfterActivation = hasSince && !rec.observedAt.Before(since)
		}
		if !coldStartVisible && !observedAfterActivation {
			continue
		}
		out = append(out, rec.event)
	}
	return out
}

func (h *configAwareCollectorHost) Stop(ctx context.Context, collectorID string) error {
	if h == nil || h.coalescer == nil {
		return nil
	}
	nowFn := h.now
	if nowFn == nil {
		nowFn = time.Now
	}
	h.mu.Lock()
	sensorKey := h.subscriberOf[collectorID]
	if anchorKey := logicalSignalKey(collectorID); anchorKey != "" {
		if h.lastStop == nil {
			h.lastStop = make(map[string]time.Time)
		}
		if h.lastStopSeq == nil {
			h.lastStopSeq = make(map[string]uint64)
		}
		h.lastStop[anchorKey] = nowFn().UTC()
		if buf := h.buffers[sensorKey]; buf != nil {
			h.lastStopSeq[anchorKey] = buf.latestSeq()
		} else {
			delete(h.lastStopSeq, anchorKey)
		}
		h.pruneStopAnchorsLocked(nowFn().UTC())
	}
	if delivery := h.deliveries[collectorID]; delivery != nil {
		delivery.stop()
		delete(h.deliveries, collectorID)
	}
	if cancel := h.cancels[collectorID]; cancel != nil {
		cancel()
		delete(h.cancels, collectorID)
	}
	if sensorKey != "" {
		delete(h.subscriberOf, collectorID)
		h.sensorCount[sensorKey]--
		if h.sensorCount[sensorKey] <= 0 {
			delete(h.sensorCount, sensorKey)
			delete(h.buffers, sensorKey)
		}
	}
	h.mu.Unlock()
	err := h.coalescer.Stop(ctx, collectorID)
	if h.cursors != nil {
		h.cursors.detachLogical(collectorID)
	}
	return err
}

func (h *configAwareCollectorHost) pruneStopAnchorsLocked(now time.Time) {
	if len(h.lastStop) == 0 {
		return
	}
	cutoff := now.Add(-stopAnchorRetention)
	for key, at := range h.lastStop {
		if at.Before(cutoff) {
			delete(h.lastStop, key)
			delete(h.lastStopSeq, key)
		}
	}
	for len(h.lastStop) > maxStopAnchors {
		var oldestKey string
		var oldest time.Time
		for key, at := range h.lastStop {
			if oldestKey == "" || at.Before(oldest) {
				oldestKey = key
				oldest = at
			}
		}
		delete(h.lastStop, oldestKey)
		delete(h.lastStopSeq, oldestKey)
	}
}

func (h *configAwareCollectorHost) Kind() string {
	if h == nil || h.coalescer == nil {
		return "thalamus:"
	}
	return h.coalescer.Kind()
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
		if isVirtualSensorCollectorID(collectorID) {
			spec.ID = signalNameForVirtualSensor(spec)
			poll, err := provider.NewPoller(spec, deps)
			if err != nil {
				return nil, err
			}
			return wrapPluginPoll("", collectorID, poll, nil), nil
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
		return wrapPluginPoll(unitID, collectorID, poll, bridge.pollObserverSnapshot()), nil
	})
	if err != nil {
		return fmt.Errorf("cli: register poller %s/%s: %w", name, typeName, err)
	}
	return nil
}

func wrapPluginPoll(
	unitID, collectorID string,
	poll plugin.PollFunc,
	observer func(unitID, collectorID string, events []protocol.EventEnvelope),
) local.PollFunc {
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
		if observer != nil && len(events) > 0 {
			observer(unitID, collectorID, events)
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
