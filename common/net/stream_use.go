package net

import (
	"sync"
	"sync/atomic"
	"time"
)

// StreamWatch finds the streams that hold on to the flow control window that all streams
// of a connection share: those whose data nobody reads, be it here (a paused download) or
// at the other end (an upload to a destination that stopped to read). Few of them use it
// up, and no other stream gets any data through from then on, for as long as they last.
//
// Its zero value is ready to use.
type StreamWatch struct {
	mu      sync.Mutex
	streams map[*StreamUse]struct{}
}

// StreamUse is what one stream does.
type StreamUse struct {
	watch   *StreamWatch
	unread  atomic.Int64 // since when nobody asks for more data, 0 if that's not the case
	blocked atomic.Int64 // since when a write is blocked, 0 without one
}

// Add must be followed by Remove once the stream is closed.
func (w *StreamWatch) Add() *StreamUse {
	u := &StreamUse{watch: w}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.streams == nil {
		w.streams = map[*StreamUse]struct{}{}
	}
	w.streams[u] = struct{}{}
	return u
}

func (u *StreamUse) Remove() {
	u.watch.mu.Lock()
	defer u.watch.mu.Unlock()
	delete(u.watch.streams, u)
}

// Exhausted tells whether other streams may not get any data through because of those
// that were stuck for d. A single blocked write can be enough: the window of an HTTP/2
// connection is often as large as that of a stream.
func (w *StreamWatch) Exhausted(d time.Duration) bool {
	unread, blocked := w.count(d)
	return unread > 1 || blocked > 0
}

// Stuck returns the number of streams that were stuck for d.
func (w *StreamWatch) Stuck(d time.Duration) int {
	unread, blocked := w.count(d)
	return unread + blocked
}

func (w *StreamWatch) count(d time.Duration) (unread, blocked int) {
	limit := streamTime() - int64(d)
	w.mu.Lock()
	defer w.mu.Unlock()
	for u := range w.streams {
		if since := u.blocked.Load(); since != 0 && since <= limit {
			blocked++
		} else if since := u.unread.Load(); since != 0 && since <= limit {
			unread++
		}
	}
	return
}

var streamEpoch = time.Now()

func streamTime() int64 { return int64(time.Since(streamEpoch)) + 1 }

func (u *StreamUse) BeginRead() { u.unread.Store(0) }

// EndRead is called after each read with whether there can be more.
func (u *StreamUse) EndRead(more bool) {
	if more {
		u.unread.Store(streamTime())
	}
}

func (u *StreamUse) BeginWrite() { u.blocked.Store(streamTime()) }
func (u *StreamUse) EndWrite()   { u.blocked.Store(0) }
