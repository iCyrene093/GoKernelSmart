package httpmask

import "sync"

// writeQuota bounds the bytes that wait for their upload. Otherwise a slow path would have
// megabytes ahead of whatever another stream on the same connection wants to send.
type writeQuota struct {
	mu     sync.Mutex
	limit  int
	queued int
	freed  chan struct{} // closed once there may be room, nil when nobody waits
}

// take waits until n more bytes fit, or nothing is queued. It returns false when closed.
func (q *writeQuota) take(n int, closed <-chan struct{}) bool {
	for {
		q.mu.Lock()
		if q.queued == 0 || q.queued+n <= q.limit {
			q.queued += n
			q.mu.Unlock()
			return true
		}
		if q.freed == nil {
			q.freed = make(chan struct{})
		}
		freed := q.freed
		q.mu.Unlock()
		select {
		case <-freed:
		case <-closed:
			return false
		}
	}
}

func (q *writeQuota) give(n int) {
	q.mu.Lock()
	q.queued -= n
	q.wakeLocked()
	q.mu.Unlock()
}

func (q *writeQuota) setLimit(limit int) {
	q.mu.Lock()
	q.limit = limit
	q.wakeLocked()
	q.mu.Unlock()
}

func (q *writeQuota) wakeLocked() {
	if q.freed != nil {
		close(q.freed)
		q.freed = nil
	}
}
