package local

import (
	"container/list"
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrHandlerNotRegistered = errors.New("local: action handler not registered")
	ErrTimeoutExceeded      = errors.New("local: action timeout exceeds maximum")
)

const (
	defaultActionTimeout = 10 * time.Second
	defaultMaxTimeout    = 30 * time.Second
	defaultMaxOpRoutes   = 4096
)

type ActionHandler interface {
	Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error)
	Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error)
}

type ActionRunnerOptions struct {
	DefaultTimeout time.Duration
	MaxTimeout     time.Duration
	MaxOpRoutes    int
}

type handlerKey struct {
	provider   string
	actionType string
}

type opRouteEntry struct {
	operationID string
	key         handlerKey
}

type LocalActionRunner struct {
	defaultTimeout time.Duration
	maxTimeout     time.Duration
	maxOpRoutes    int

	mu         sync.Mutex
	handlers   map[handlerKey]ActionHandler
	opRoutes   map[string]*list.Element
	routeOrder *list.List
}

var _ spi.ActionRunner = (*LocalActionRunner)(nil)

func NewLocalActionRunner(opts ActionRunnerOptions) (*LocalActionRunner, error) {
	if opts.DefaultTimeout < 0 {
		return nil, errors.New("local: default timeout must not be negative")
	}
	if opts.MaxTimeout < 0 {
		return nil, errors.New("local: max timeout must not be negative")
	}
	if opts.MaxOpRoutes < 0 {
		return nil, errors.New("local: max operation routes must not be negative")
	}
	maxTimeout := opts.MaxTimeout
	if maxTimeout == 0 {
		maxTimeout = defaultMaxTimeout
	}
	if opts.DefaultTimeout > maxTimeout {
		return nil, errors.New("local: default timeout must not exceed max timeout")
	}
	defaultTimeout := opts.DefaultTimeout
	if defaultTimeout == 0 {
		defaultTimeout = min(defaultActionTimeout, maxTimeout)
	}
	maxOpRoutes := opts.MaxOpRoutes
	if maxOpRoutes == 0 {
		maxOpRoutes = defaultMaxOpRoutes
	}
	return &LocalActionRunner{
		defaultTimeout: defaultTimeout,
		maxTimeout:     maxTimeout,
		maxOpRoutes:    maxOpRoutes,
		handlers:       make(map[handlerKey]ActionHandler),
		opRoutes:       make(map[string]*list.Element),
		routeOrder:     list.New(),
	}, nil
}

func (*LocalActionRunner) Kind() string { return "local" }

func (r *LocalActionRunner) RegisterHandler(provider, actionType string, h ActionHandler) error {
	if strings.TrimSpace(provider) == "" {
		return errors.New("local: handler provider must not be blank")
	}
	if strings.TrimSpace(actionType) == "" {
		return errors.New("local: handler action type must not be blank")
	}
	if isNilInterface(h) {
		return errors.New("local: action handler must not be nil")
	}
	key := handlerKey{provider: provider, actionType: actionType}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.handlers[key]; exists {
		return ErrAlreadyRegistered
	}
	r.handlers[key] = h
	return nil
}

func (r *LocalActionRunner) BindOperation(operationID, provider, actionType string) error {
	if strings.TrimSpace(operationID) == "" {
		return errors.New("local: operation ID must not be blank")
	}
	if strings.TrimSpace(provider) == "" {
		return errors.New("local: provider must not be blank")
	}
	if strings.TrimSpace(actionType) == "" {
		return errors.New("local: action type must not be blank")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bindLocked(operationID, handlerKey{provider: provider, actionType: actionType})
	return nil
}

func (r *LocalActionRunner) bindLocked(operationID string, key handlerKey) {
	if elem, exists := r.opRoutes[operationID]; exists {
		if entry, ok := elem.Value.(*opRouteEntry); ok {
			entry.key = key
		}
		r.routeOrder.MoveToBack(elem)
		return
	}
	if r.routeOrder.Len() >= r.maxOpRoutes {
		if front := r.routeOrder.Front(); front != nil {
			if old, ok := front.Value.(*opRouteEntry); ok {
				delete(r.opRoutes, old.operationID)
			}
			r.routeOrder.Remove(front)
		}
	}
	elem := r.routeOrder.PushBack(&opRouteEntry{operationID: operationID, key: key})
	r.opRoutes[operationID] = elem
}

func (r *LocalActionRunner) UnbindOperation(operationID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if elem, exists := r.opRoutes[operationID]; exists {
		delete(r.opRoutes, operationID)
		r.routeOrder.Remove(elem)
	}
}

func (r *LocalActionRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	if err := req.Validate(); err != nil {
		return spi.ActionReceipt{}, err
	}
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return spi.ActionReceipt{}, err
	}
	timeout := req.Timeout
	if timeout == 0 {
		timeout = r.defaultTimeout
	}
	if timeout > r.maxTimeout {
		return spi.ActionReceipt{}, ErrTimeoutExceeded
	}
	handler, err := r.handlerForExecute(req)
	if err != nil {
		return spi.ActionReceipt{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return handler.Execute(callCtx, req)
}

func (r *LocalActionRunner) handlerForExecute(req spi.ActionRequest) (ActionHandler, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := handlerKey{provider: req.Provider, actionType: req.ActionType}
	handler, ok := r.handlers[key]
	if !ok {
		return nil, ErrHandlerNotRegistered
	}
	r.bindLocked(req.Causal.OperationID, key)
	return handler, nil
}

func (r *LocalActionRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	if strings.TrimSpace(operationID) == "" {
		return spi.ActionReceipt{}, errors.New("local: operation ID must not be blank")
	}
	handler, err := r.handlerForReconcile(operationID, remoteRef)
	if err != nil {
		return spi.ActionReceipt{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, r.defaultTimeout)
	defer cancel()
	return handler.Reconcile(callCtx, operationID, remoteRef)
}

func (r *LocalActionRunner) handlerForReconcile(operationID, remoteRef string) (ActionHandler, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key, ok := r.routeKeyLocked(operationID)
	if !ok {
		key, ok = parseRemoteRef(remoteRef)
	}
	if !ok {
		return nil, ErrHandlerNotRegistered
	}
	handler, ok := r.handlers[key]
	if !ok {
		return nil, ErrHandlerNotRegistered
	}
	return handler, nil
}

func (r *LocalActionRunner) routeKeyLocked(operationID string) (handlerKey, bool) {
	elem, ok := r.opRoutes[operationID]
	if !ok {
		return handlerKey{}, false
	}
	entry, ok := elem.Value.(*opRouteEntry)
	if !ok {
		return handlerKey{}, false
	}
	return entry.key, true
}

func parseRemoteRef(remoteRef string) (handlerKey, bool) {
	colon := strings.Index(remoteRef, ":")
	if colon < 0 {
		return handlerKey{}, false
	}
	if strings.TrimSpace(remoteRef[colon+1:]) == "" {
		return handlerKey{}, false
	}
	prefix := remoteRef[:colon]
	dot := strings.Index(prefix, ".")
	if dot < 0 {
		return handlerKey{}, false
	}
	provider := prefix[:dot]
	actionType := prefix[dot+1:]
	if strings.TrimSpace(provider) == "" || strings.TrimSpace(actionType) == "" {
		return handlerKey{}, false
	}
	return handlerKey{provider: provider, actionType: actionType}, true
}
