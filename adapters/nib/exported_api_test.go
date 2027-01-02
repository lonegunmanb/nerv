package nibadapter_test

import (
	"context"
	"encoding/json"
	"net/http"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
)

// Compile-time proof that the exported adapters/nib production API uses no
// sofa/nib types: this external test package never imports sofa/nib.
var (
	_ func(nibadapter.ExecutorConfig) (*nibadapter.Executor, error)                                                                                  = nibadapter.NewExecutor
	_ func(*nibadapter.Executor, context.Context, string, uint64, json.RawMessage) (nibadapter.ExecutorOutcome, error)                               = (*nibadapter.Executor).ExecuteTask
	_ func(*nibadapter.Executor, context.Context, nibadapter.InteractionRequest, func(nibadapter.InteractionEvent) error) error                      = (*nibadapter.Executor).Interact
	_ func(*nibadapter.Executor, any) error                                                                                                          = (*nibadapter.Executor).Mount
	_ func() *nibadapter.TerminalNotifier                                                                                                            = nibadapter.NewTerminalNotifier
	_ func(*nibadapter.TerminalNotifier, nibadapter.OwnerRef, nibadapter.TerminalReceipt)                                                            = (*nibadapter.TerminalNotifier).Notify
	_ func(*nibadapter.TerminalNotifier, nibadapter.OwnerRef, string, uint64)                                                                        = (*nibadapter.TerminalNotifier).Activate
	_ func(*nibadapter.TerminalNotifier, nibadapter.OwnerRef) map[string]nibadapter.TaskObservation                                                  = (*nibadapter.TerminalNotifier).Snapshot
	_ func(*nibadapter.Adapter, context.Context, string, nibadapter.InteractionRequest, *http.Client, func(nibadapter.InteractionEvent) error) error = (*nibadapter.Adapter).InteractTask
)
