package httpht

import (
	"testing"
	"time"
)

// On a slow path, what waits for the server must not take long to get there, as it is in
// front of the first bytes of any other stream.
func TestUnansweredFollowsPath(t *testing.T) {
	c := &clientConn{acks: map[uint32]bool{}, limit: firstUnanswered}
	c.cond.L = &c.mu
	push := func(took time.Duration) int {
		c.full, c.sent = true, 1000
		c.answered(c.low, 1000, time.Now(), took)
		if c.sent != 0 {
			t.Fatalf("%d bytes unanswered", c.sent)
		}
		return c.limit
	}
	const roundTrip = 600 * time.Millisecond
	if limit := push(roundTrip); limit != 2*firstUnanswered {
		t.Fatalf("limit %d after a fast push", limit)
	}
	if limit := push(roundTrip + slowPush/2 + fastPush/2); limit != 2*firstUnanswered {
		t.Fatalf("limit %d after a push in between", limit)
	}
	c.answered(c.low, 0, c.changed.Add(-time.Second), roundTrip+2*slowPush)
	if c.limit != 2*firstUnanswered {
		t.Fatalf("limit %d after a push from before its last change", c.limit)
	}
	for i := 0; i < 10; i++ {
		push(roundTrip + 2*slowPush)
	}
	if c.limit != minUnanswered {
		t.Fatalf("limit %d on a slow path", c.limit)
	}
	c.full = false
	c.answered(c.low, 0, time.Now(), roundTrip)
	if c.limit != minUnanswered {
		t.Fatalf("limit %d although it was never reached", c.limit)
	}
	for i := 0; i < 10; i++ {
		push(roundTrip)
	}
	if c.limit != maxUnanswered {
		t.Fatalf("limit %d on a fast path", c.limit)
	}
}
