package net

import (
	"sync"
	"time"
)

const (
	starvedMinWindow   = 10 * time.Second
	starvedMaxWindow   = 10 * time.Minute
	starvedMinStreams  = 5
	starvedStreamBytes = 1200
)

// StarvedWatch finds the QUIC connections of which only small packets get through.
//
// When the MTU of a path shrinks below what a connection has found out before, its large
// packets are lost for good, as QUIC sends them again in the same size. The small ones
// still arrive, so the connection looks alive while no stream gets its data. A new
// connection finds out the new MTU.
//
// The sign of it is that many streams were opened but next to nothing came back. That may
// also be due to the destinations, so the watch becomes more patient each time.
type StarvedWatch struct {
	limit   *StarvedLimit
	mark    uint64 // the received bytes at since
	streams uint64 // opened since then
	since   time.Time
	good    uint64 // streams that got their data
}

// StarvedLimit is shared by the connections to one server. Its zero value is ready to use.
type StarvedLimit struct {
	mu     sync.Mutex
	window time.Duration
}

func (l *StarvedLimit) Watch() StarvedWatch { return StarvedWatch{limit: l} }

func (l *StarvedLimit) get() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.window < starvedMinWindow {
		l.window = starvedMinWindow
	}
	return l.window
}

func (l *StarvedLimit) set(window time.Duration) {
	if window > starvedMaxWindow {
		window = starvedMaxWindow
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.window = window
}

// Open is called for each new stream with the bytes that the connection has received, or 0
// without one. It reports whether the stream needs another connection. It must not be
// called concurrently.
func (w *StarvedWatch) Open(now time.Time, received uint64) bool {
	if w.limit == nil || received == 0 {
		return false
	}
	if w.since.IsZero() || received < w.mark { // or it is another connection
		w.mark, w.streams, w.since = received, 1, now
		return false
	}
	if received-w.mark >= w.streams*starvedStreamBytes {
		if w.good += w.streams; w.good >= starvedMinStreams {
			w.limit.set(starvedMinWindow)
		}
		w.mark, w.streams, w.since = received, 1, now
		return false
	}
	if window := w.limit.get(); w.streams >= starvedMinStreams && now.Sub(w.since) >= window {
		w.limit.set(2 * window)
		w.mark, w.streams, w.since = received, 1, now
		return true
	}
	w.streams++
	return false
}
