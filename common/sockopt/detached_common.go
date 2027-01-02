package sockopt

import "syscall"

// RawConnDetached reports whether a socket is bound to an interface that doesn't exist
// anymore. Nothing can leave by it, not even when a new interface has the same name and
// address, and the system doesn't tell. It may not be known.
func RawConnDetached(rc syscall.RawConn) (detached, known bool) {
	_ = rc.Control(func(fd uintptr) {
		detached, known = isDetached(fd)
	})
	return
}
