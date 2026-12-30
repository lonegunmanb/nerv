package reflex_test

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actorrt"
)

type qcCountingState struct {
	actorrt.StateManager
	sets  int
	saves int
}

func (s *qcCountingState) Set(ctx context.Context, key string, val any) error {
	s.sets++
	return s.StateManager.Set(ctx, key, val)
}

func (s *qcCountingState) Save(ctx context.Context) error {
	s.saves++
	return s.StateManager.Save(ctx)
}

func TestQCRevokeEpochAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "revoke-epoch.sqlite")
	store := openReflexStore(t, path)
	sm, err := store.StateManager("reflex", reflexID)
	mustReflex(t, err)
	tracked := &qcCountingState{StateManager: sm}
	actor := newReflex(tracked, &reflexIO{}, &runnerSpy{})

	resp, err := actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: 8})
	mustReflex(t, err)
	if !resp.Revoked {
		t.Fatalf("revoke at 8 = %+v; want revoked", resp)
	}
	beforeDupEnv, beforeDupState := assertPhase(t, tracked, actors.ReflexIdle, true)
	if beforeDupState.State.MinAuthzEpoch != 8 {
		t.Fatalf("epoch after first revoke = %d; want 8", beforeDupState.State.MinAuthzEpoch)
	}
	sets, saves := tracked.sets, tracked.saves

	resp, err = actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: 8})
	mustReflex(t, err)
	if !resp.Revoked {
		t.Fatalf("duplicate revoke at 8 = %+v; want revoked", resp)
	}
	if tracked.sets != sets || tracked.saves != saves {
		t.Fatalf("duplicate revoke staged or saved state: sets=%d->%d saves=%d->%d", sets, tracked.sets, saves, tracked.saves)
	}
	dupEnv, dupState := assertPhase(t, tracked, actors.ReflexIdle, true)
	if !reflect.DeepEqual(beforeDupEnv, dupEnv) || !reflect.DeepEqual(beforeDupState, dupState) {
		t.Fatalf("duplicate revoke mutated state: before=%+v %+v; after=%+v %+v", beforeDupEnv, beforeDupState, dupEnv, dupState)
	}

	resp, err = actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: 9})
	mustReflex(t, err)
	if !resp.Revoked {
		t.Fatalf("revoke at 9 = %+v; want revoked", resp)
	}
	env9, state9 := assertPhase(t, tracked, actors.ReflexIdle, true)
	if state9.State.MinAuthzEpoch != 9 || env9.Control.Phase != actors.ReflexIdle {
		t.Fatalf("revoke at 9 did not durably advance epoch without phase change: %+v %+v", env9, state9)
	}
	mustReflex(t, store.Close())

	reopened := openReflexStore(t, path)
	fresh, err := reopened.StateManager("reflex", reflexID)
	mustReflex(t, err)
	reopenedEnv, reopenedState := assertPhase(t, fresh, actors.ReflexIdle, true)
	if reopenedState.State.MinAuthzEpoch != 9 {
		t.Fatalf("reopened MinAuthzEpoch = %d; want 9", reopenedState.State.MinAuthzEpoch)
	}
	if !reopenedEnv.Control.Revoked || !reopenedState.State.Revoked {
		t.Fatalf("revoked flag lost across restart: %+v %+v", reopenedEnv, reopenedState)
	}

	freshActor := newReflex(fresh, &reflexIO{}, &runnerSpy{})
	_, err = freshActor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: 8})
	if err == nil || !strings.Contains(err.Error(), "rolls back current epoch") {
		t.Fatalf("out-of-order revoke error = %v; want rollback rejection", err)
	}
	afterEnv, afterState := assertPhase(t, fresh, actors.ReflexIdle, true)
	if afterState.State.MinAuthzEpoch != 9 || !reflect.DeepEqual(reopenedEnv, afterEnv) || !reflect.DeepEqual(reopenedState, afterState) {
		t.Fatalf("rejected revoke mutated state: before=%+v %+v; after=%+v %+v", reopenedEnv, reopenedState, afterEnv, afterState)
	}
}
