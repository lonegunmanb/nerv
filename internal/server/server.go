package server

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
)

type ServerConfig struct {
	ListenAddr string
	Auth       AuthConfig
	Store      store.Store
	Observer   RuntimeObserver
	Mover      UnitMover
	Shadow     ShadowReader
	Neurons    NeuronObserver
	Blindspot  BlindspotReader
	NibIngress NibIngressHandler
	DBDriver   string
	StaticFS   fs.FS
	Now        func() time.Time
}

// Server assembles the authenticated API surface, WebSocket hub, and SPA shell.
type Server struct {
	cfg     ServerConfig
	hub     WSHub
	root    http.Handler
	spa     http.Handler
	httpSrv *http.Server

	mu   sync.Mutex
	ln   net.Listener
	addr string
}

func New(cfg ServerConfig) *Server {
	s := &Server{
		cfg: cfg,
		hub: newWSHub(cfg.Store, cfg.Auth),
		spa: spaHandler(cfg.StaticFS),
	}
	s.root = s.buildRootMux()
	s.httpSrv = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s
}

func (s *Server) buildRootMux() http.Handler {
	apiMux := http.NewServeMux()
	NewDirHandler(DirHandlerConfig{
		Store:                s.cfg.Store,
		Mover:                s.cfg.Mover,
		DBDriver:             s.cfg.DBDriver,
		DevMode:              s.cfg.Auth.DevMode,
		AllowViewpointSwitch: s.cfg.Auth.AllowViewpointSwitch,
		Now:                  s.cfg.Now,
	}).RegisterRoutes(apiMux)
	NewObserveHandler(ObserveHandlerConfig{
		Store:    s.cfg.Store,
		Observer: s.cfg.Observer,
	}).RegisterObserveRoutes(apiMux)
	NewShadowHandler(ShadowHandlerConfig{
		Store:  s.cfg.Store,
		Shadow: s.cfg.Shadow,
	}).RegisterShadowRoutes(apiMux)
	NewNeuronHandler(NeuronHandlerConfig{
		Store:     s.cfg.Store,
		Neurons:   s.cfg.Neurons,
		Blindspot: s.cfg.Blindspot,
	}).RegisterNeuronRoutes(apiMux)
	notFound := func(w http.ResponseWriter, _ *http.Request) { WriteNotFound(w) }
	apiMux.HandleFunc("/api", notFound)
	apiMux.HandleFunc("/api/", notFound)
	authedAPI := AuthMiddleware(s.cfg.Auth)(apiMux)

	rootMux := http.NewServeMux()
	rootMux.Handle("GET /api/v1/ws", http.HandlerFunc(s.hub.HandleWS))
	rootMux.HandleFunc("POST /api/v1/nib/ingress/{collector_id}", s.handleNibIngress)
	rootMux.Handle("/api", authedAPI)
	rootMux.Handle("/api/", authedAPI)
	rootMux.Handle("/", s.spa)
	return rootMux
}

func (s *Server) Hub() *WSHub { return &s.hub }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.root == nil {
		http.NotFound(w, r)
		return
	}
	p := r.URL.Path
	if p == "/api" || strings.HasPrefix(p, "/api/") {
		s.root.ServeHTTP(w, r)
		return
	}
	s.spa.ServeHTTP(w, r)
}

func spaHandler(staticFS fs.FS) http.Handler {
	if staticFS == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestPath := r.URL.Path
		if requestPath == "" {
			requestPath = "/"
		}
		if !strings.HasPrefix(requestPath, "/") || strings.ContainsAny(requestPath, "\\\x00") {
			http.NotFound(w, r)
			return
		}
		for _, segment := range strings.Split(requestPath, "/") {
			if segment == "." || segment == ".." {
				http.NotFound(w, r)
				return
			}
		}
		rel := strings.TrimPrefix(path.Clean(requestPath), "/")
		if rel == "" || rel == "index.html" {
			serveSPAIndex(staticFS, w, r)
			return
		}
		if !fs.ValidPath(rel) {
			http.NotFound(w, r)
			return
		}
		info, err := fs.Stat(staticFS, rel)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) && path.Ext(rel) == "" {
				serveSPAIndex(staticFS, w, r)
				return
			}
			http.NotFound(w, r)
			return
		}
		if info.IsDir() || !info.Mode().IsRegular() {
			http.NotFound(w, r)
			return
		}
		data, err := fs.ReadFile(staticFS, rel)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, info.Name(), info.ModTime(), bytes.NewReader(data))
	})
}

func serveSPAIndex(staticFS fs.FS, w http.ResponseWriter, r *http.Request) {
	data, err := fs.ReadFile(staticFS, "index.html")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func (s *Server) Start(ctx context.Context) error {
	if s == nil {
		return errors.New("server: nil server")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	listenCtx := ctx
	if listenCtx == nil {
		listenCtx = context.Background()
	}
	var listenConfig net.ListenConfig
	ln, err := listenConfig.Listen(listenCtx, "tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.ln != nil {
		s.mu.Unlock()
		_ = ln.Close()
		return errors.New("server: already started")
	}
	s.ln = ln
	s.addr = ln.Addr().String()
	srv := s.httpSrv
	s.mu.Unlock()
	go func() {
		_ = srv.Serve(ln)
	}()
	return nil
}

func (s *Server) Addr() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	srv := s.httpSrv
	ln := s.ln
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := srv.Shutdown(ctx)
	if ln != nil {
		if closeErr := ln.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}
