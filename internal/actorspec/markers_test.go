package actorspec_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorspec"
)

type testDomain struct{}
type testEffects struct{}

func (testDomain) IsActorDomain()   {}
func (testEffects) IsActorEffects() {}

func TestControlMarkers(t *testing.T) {
	t.Parallel()
	var domain actorspec.Domain = testDomain{}
	var effects actorspec.Effects = testEffects{}
	domain.IsActorDomain()
	effects.IsActorEffects()

	var ctx actorspec.Ctx
	ctx.Require(false)
	ctx.BranchRequire(false)
	ctx.SingleFlight()
	ctx.Emit("actor_to_self", "gate", "gate-1", "apply", "count", 3)
	ctx.WakeSelf("apply", "retry")
	ctx.ScheduleReminder("test", time.Second)
	ctx.CancelReminder("test")
}

func TestValueMarkers(t *testing.T) {
	t.Parallel()
	ignored := errors.New("marker ignores errors at runtime")
	assertMarker(t, "Eval", actorspec.Eval(7, ignored), 7)
	assertMarker(t, "EvalResp", actorspec.EvalResp("out", []int{1}, ignored), "out")
	assertMarker(t, "DomainResp", actorspec.DomainResp[*testDomain](), (*testDomain)(nil))
	assertMarker(t, "PinID", actorspec.PinID("actor-1"), "actor-1")
	assertMarker(t, "OutboxEmpty", actorspec.OutboxEmpty(), true)
	for _, row := range []struct{ lhs, rhs, want bool }{
		{false, false, true}, {false, true, true}, {true, false, false}, {true, true, true},
	} {
		if got := actorspec.Implies(row.lhs, row.rhs); got != row.want {
			t.Errorf("Implies(%t, %t) = %t, want %t", row.lhs, row.rhs, got, row.want)
		}
	}
}

func TestContainerMarkers(t *testing.T) {
	t.Parallel()
	set := []int{1, 2}
	assertMarker(t, "SetHas", actorspec.SetHas(set, 1), false)
	assertMarker(t, "SetLen", actorspec.SetLen(set), 0)
	assertMarker(t, "SetPeek", actorspec.SetPeek(set), 0)
	actorspec.SetAdd(&set, 3)
	assertMarker(t, "SetAdd input", set, []int{1, 2})
	actorspec.SetDel(&set, 1)
	assertMarker(t, "SetDel input", set, []int{1, 2})

	seq := []string{"head", "tail"}
	assertMarker(t, "SeqLen", actorspec.SeqLen(seq), 0)
	assertMarker(t, "SeqHas", actorspec.SeqHas(seq, "head"), false)
	assertMarker(t, "SeqHead", actorspec.SeqHead(seq), "")
	assertMarker(t, "SeqTail", actorspec.SeqTail(seq), []string(nil))
	assertMarker(t, "SeqAppend", actorspec.SeqAppend(seq, "last"), []string(nil))
	assertMarker(t, "SeqPrepend", actorspec.SeqPrepend("first", seq), []string(nil))
	assertMarker(t, "SeqRemove", actorspec.SeqRemove(seq, "head"), []string(nil))
	assertMarker(t, "sequence input", seq, []string{"head", "tail"})

	m := map[string]int{"key": 1}
	assertMarker(t, "MapGet", actorspec.MapGet(m, "key"), 0)
	actorspec.MapSet(&m, "key", 2)
	assertMarker(t, "MapSet input", m, map[string]int{"key": 1})
	actorspec.MapDel(&m, "key")
	assertMarker(t, "MapDel input", m, map[string]int{"key": 1})
}

func assertMarker[T any](t *testing.T, name string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", name, got, want)
	}
}
