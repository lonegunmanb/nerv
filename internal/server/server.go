package server

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
)

type ServerConfig struct {
	ListenAddr string
	Auth       AuthConfig
	Store      store.Store
	Observer   RuntimeObserver
	Mover      UnitMover
	DBDriver   string
	StaticFS   fs.FS
	Now        func() time.Time
}

// Server reserves the HTTP and WebSocket assembly surface for Slice 042.
type Server struct{ hub WSHub }

func New(ServerConfig) *Server { return &Server{} }

func (s *Server) Hub() *WSHub { return &s.hub }

func (*Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "server not implemented", http.StatusNotImplemented)
}

func (*Server) Start(context.Context) error { return errors.New("server listener not implemented") }

func (*Server) Addr() string { return "" }

func (*Server) Shutdown(context.Context) error { return nil }
