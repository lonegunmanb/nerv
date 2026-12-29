package domain

import (
	secure "crypto/rand" // want "\\[HP002\\]"
	"errors"
	random "math/rand"     // want "\\[HP002\\]"
	random2 "math/rand/v2" // want "\\[HP002\\]"
	_ "net/http"           // want "\\[HP002\\]"
	_ "os"                 // want "\\[HP002\\]"
	_ "sync"               // want "\\[HP001\\]"
	_ "sync/atomic"        // want "\\[HP001\\]"
	"text/template"
	t "time"
)

var shared int // want "\\[HP003\\]"
const errMessage = "not a literal at the call site"

var ErrComputed = errors.New(errMessage)   // want "\\[HP003\\]"
var namedTemplate = template.New("sample") // want "\\[HP003\\]"

func Concurrent(ch chan int) { // want "\\[HP001\\]"
	go func() {}() // want "\\[HP001\\]"
	ch <- 1        // want "\\[HP001\\]"
	_ = <-ch       // want "\\[HP001\\]"
}

func Nondeterministic() {
	_ = t.Now()                   // want "\\[HP004\\]"
	_ = t.Since(t.Time{})         // want "\\[HP004\\]"
	_ = t.Until(t.Time{})         // want "\\[HP004\\]"
	t.Sleep(0)                    // want "\\[HP004\\]"
	_ = t.After(1)                // want "\\[HP004\\]"
	_ = t.Tick(1)                 // want "\\[HP004\\]"
	_ = t.NewTimer(1)             // want "\\[HP004\\]"
	_ = t.NewTicker(1)            // want "\\[HP004\\]"
	_ = t.AfterFunc(1, func() {}) // want "\\[HP004\\]"
	_ = random.Int()              // want "\\[HP004\\]"
	_ = random2.Uint64()          // want "\\[HP004\\]"
	_, _ = secure.Read(nil)       // want "\\[HP004\\]"
}

type cache map[string]int
type stream chan int // want "\\[HP001\\]"

type Service struct {
	events   stream                  // want "\\[HP005\\]"
	cached   cache                   // want "\\[HP005\\]"
	nested   struct{ entries []int } // want "\\[HP005\\]"
	callback func()                  // want "\\[HP005\\]"
	ptr      *int                    // want "\\[HP005\\]"
	value    any                     // want "\\[HP005\\]"
	sub      struct{ deeper struct{ field int } }
}

func (s *Service) Step() {
	s.sub.deeper.field = 1  // want "\\[HP005\\]"
	s.sub.deeper.field++    // want "\\[HP005\\]"
	_ = &s.sub.deeper.field // want "\\[HP005\\]"
	local := s.sub
	local.deeper.field++
	_ = &local.deeper.field
}

type Validator struct {
	count int
}

func (v *Validator) Validate() {
	v.count++ // want "\\[HP005\\]"
}
