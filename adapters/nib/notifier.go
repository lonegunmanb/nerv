package nibadapter

import (
	"sync"
	"time"

	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
)

// OwnerRef identifies the nib task owner that receives terminal notifications.
// It intentionally exposes no sofa/nib types.
type OwnerRef struct {
	Namespace string
	Kind      string
	ID        string
	SubID     string
}

// TerminalReceipt is the zero-nib view of one nib terminal task receipt.
type TerminalReceipt struct {
	TaskID     string
	Generation uint64
	Status     string
	FinishedAt time.Time
}

// TaskObservation reports the current generation and status along with the
// number of accepted terminal effects for one tracked task.
type TaskObservation struct {
	Generation      uint64
	Status          string
	FinishedAt      time.Time
	TerminalEffects int
}

// TerminalEffect is invoked exactly once for each accepted terminal receipt.
// It is called outside the notifier lock and must be safe for concurrent use.
type TerminalEffect func(owner OwnerRef, receipt TerminalReceipt)

// TerminalNotifier is nerv's ingress-side handler for nib terminal
// notifications. It fences receipts by owner, task ID, and generation:
// duplicate deliveries are ignored, stale generations and superseded tasks are
// rejected, and every accepted terminal receipt settles its task exactly once.
type TerminalNotifier struct {
	mu     sync.Mutex
	owners map[OwnerRef]*ownerNotificationState
	effect TerminalEffect
}

type ownerNotificationState struct {
	tasks  map[string]*notifiedTaskState
	active string
}

type notifiedTaskState struct {
	generation uint64
	status     string
	finishedAt time.Time
	terminal   bool
	effects    int
}

// NewTerminalNotifier constructs an empty terminal-notification handler.
func NewTerminalNotifier() *TerminalNotifier {
	return NewTerminalNotifierWithEffect(nil)
}

// NewTerminalNotifierWithEffect constructs a terminal-notification handler that
// invokes effect exactly once for every accepted terminal receipt.
func NewTerminalNotifierWithEffect(effect TerminalEffect) *TerminalNotifier {
	return &TerminalNotifier{
		owners: make(map[OwnerRef]*ownerNotificationState),
		effect: effect,
	}
}

// Activate seeds a running task for owner and generation. A newer task becomes
// the owner's current task without requiring a terminal receipt for the older
// task; superseded tasks stay visible as running observations. Stale
// activations never supersede a newer generation or re-arm a settled task.
func (n *TerminalNotifier) Activate(owner OwnerRef, taskID string, generation uint64) {
	if n == nil || taskID == "" {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.owners == nil {
		n.owners = make(map[OwnerRef]*ownerNotificationState)
	}
	state := n.owners[owner]
	if state == nil {
		state = &ownerNotificationState{tasks: make(map[string]*notifiedTaskState)}
		n.owners[owner] = state
	}
	existing := state.tasks[taskID]
	if existing != nil && existing.generation > generation {
		return
	}
	if existing != nil && existing.generation == generation && existing.terminal {
		return
	}
	active := state.tasks[state.active]
	if active != nil && active.generation > generation {
		if existing == nil {
			state.tasks[taskID] = &notifiedTaskState{
				generation: generation,
				status:     string(nibmodel.TaskStatusRunning),
			}
		}
		return
	}
	if existing != nil && existing.generation == generation {
		if active == nil || active.generation < generation {
			state.active = taskID
		}
		return
	}
	state.tasks[taskID] = &notifiedTaskState{
		generation: generation,
		status:     string(nibmodel.TaskStatusRunning),
	}
	if active == nil || active.generation < generation || state.active == taskID {
		state.active = taskID
	}
}

// Notify applies one terminal receipt for owner. Unknown tasks, stale
// generations, superseded tasks, and duplicate terminal deliveries are ignored.
func (n *TerminalNotifier) Notify(owner OwnerRef, receipt TerminalReceipt) {
	if n == nil || receipt.TaskID == "" {
		return
	}
	if !nibmodel.TaskStatus(receipt.Status).IsTerminal() {
		return
	}
	var effect TerminalEffect
	n.mu.Lock()
	if state := n.owners[owner]; state != nil {
		if task := state.tasks[receipt.TaskID]; task != nil &&
			task.generation == receipt.Generation &&
			state.active == receipt.TaskID &&
			!task.terminal {
			task.status = receipt.Status
			task.finishedAt = receipt.FinishedAt
			task.terminal = true
			task.effects++
			effect = n.effect
		}
	}
	n.mu.Unlock()
	if effect != nil {
		effect(owner, receipt)
	}
}

// Snapshot returns a detached view of owner's tasks keyed by task ID.
func (n *TerminalNotifier) Snapshot(owner OwnerRef) map[string]TaskObservation {
	out := make(map[string]TaskObservation)
	if n == nil {
		return out
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	state := n.owners[owner]
	if state == nil {
		return out
	}
	for taskID, task := range state.tasks {
		out[taskID] = TaskObservation{
			Generation:      task.generation,
			Status:          task.status,
			FinishedAt:      task.finishedAt,
			TerminalEffects: task.effects,
		}
	}
	return out
}

// activateTaskNotification is the production submission boundary for terminal
// notifications. It is used by task/action submission and by the conformance
// fixture so both exercise the same owner/task/generation registration path.
func (a *Adapter) activateTaskNotification(owner nibmodel.OwnerRef, taskID string, generation uint64) {
	if a == nil || a.notifier == nil {
		return
	}
	a.notifier.activateNib(owner, taskID, generation)
}

// adoptTerminalNotification is the production terminal-poll boundary for
// terminal notifications. Authenticated task snapshots are adopted here and
// duplicate or stale deliveries are fenced by TerminalNotifier.
func (a *Adapter) adoptTerminalNotification(owner nibmodel.OwnerRef, receipt nibtask.TerminalReceipt) {
	if a == nil || a.notifier == nil {
		return
	}
	a.notifier.notifyNib(owner, receipt)
}

// activateNib adapts nib's generated TaskActor registration boundary.
func (n *TerminalNotifier) activateNib(owner nibmodel.OwnerRef, taskID string, generation uint64) {
	n.Activate(ownerRefFromNib(owner), taskID, generation)
}

// notifyNib adapts nib's generated TaskActor terminal hook.
func (n *TerminalNotifier) notifyNib(owner nibmodel.OwnerRef, receipt nibtask.TerminalReceipt) {
	n.Notify(ownerRefFromNib(owner), TerminalReceipt{
		TaskID:     receipt.TaskID,
		Generation: receipt.Generation,
		Status:     string(receipt.Status),
		FinishedAt: receipt.FinishedAt,
	})
}

func ownerRefFromNib(owner nibmodel.OwnerRef) OwnerRef {
	return OwnerRef{
		Namespace: owner.Namespace,
		Kind:      owner.Kind,
		ID:        owner.ID,
		SubID:     owner.SubID,
	}
}
