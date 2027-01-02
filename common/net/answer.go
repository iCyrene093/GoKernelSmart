package net

import (
	"sync/atomic"
	"time"
)

// answerTimeout is how long a stream waits before it asks whether the path is dead. That is
// longer than a dial may take, so that a short interruption makes no difference.
var answerTimeout = 10 * time.Second

// AnswerWait ends a stream that began on a connection whose path had died before, or did so
// right then. Over a connection of its own, the dial would have failed. This one only looks
// open, and the application would wait until the connection is given up: a minute, or a
// quarter of an hour without a limit for it.
//
// Streams that got an answer go on, they may have more to lose, and the path may recover.
//
// Its zero value is ready to use.
type AnswerWait struct {
	begun atomic.Bool
	done  atomic.Bool
	timer atomic.Pointer[time.Timer]
}

// Begin must be called before something is written. If it returns true, Watch must follow.
func (w *AnswerWait) Begin() bool {
	return !w.begun.Load() && w.begun.CompareAndSwap(false, true)
}

// Watch calls end if the path is dead, unless Done was called before. That takes that nothing
// arrives on the connection from now on, which received counts, and that dead agrees. It gets
// for how long nothing must have arrived. Once something did, the path worked, and the answer
// may take its time.
func (w *AnswerWait) Watch(received func() uint64, dead func(d time.Duration) bool, end func()) {
	seen := received()
	var check func()
	wait := func() {
		timer := time.AfterFunc(answerTimeout, check)
		w.timer.Store(timer)
		if w.done.Load() {
			timer.Stop()
		}
	}
	check = func() {
		switch {
		case w.done.Load() || received() != seen:
		case dead(answerTimeout):
			end()
		default:
			wait()
		}
	}
	wait()
}

// Done must be called with the first answer, and when the stream is closed.
func (w *AnswerWait) Done() {
	if w.done.Load() {
		return
	}
	w.done.Store(true)
	if timer := w.timer.Load(); timer != nil {
		timer.Stop()
	}
}
