package sockopt

import (
	"syscall"
	"time"
)

// RawConnUnacknowledged returns for how long the peer of a TCP connection has acknowledged
// nothing, while the system sends the same data again and again. It is 0 if that isn't the
// case, or not known.
func RawConnUnacknowledged(rc syscall.RawConn) (since time.Duration) {
	_ = rc.Control(func(fd uintptr) {
		since = unacknowledged(fd)
	})
	return
}
