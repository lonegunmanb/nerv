//go:build !with_tla

package actorrt

import "io"

func SetTraceWriter(w io.Writer)                {}
func EmitTransitionTrace(trace TransitionTrace) {}
