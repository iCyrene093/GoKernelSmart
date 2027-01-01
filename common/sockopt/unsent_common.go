package sockopt

import "syscall"

// maxUnsent is what a TCP connection may hold back besides the data on its way. On a fast
// path it is used up within a millisecond, which is still long enough to get more.
const maxUnsent = 128 * 1024

// RawConnLimitUnsent is for a TCP connection that carries many streams. The system otherwise
// takes several times what the path can hold, and then whatever a stream sends comes after
// seconds of an upload of another one.
func RawConnLimitUnsent(rc syscall.RawConn) (err error) {
	var innerErr error
	err = rc.Control(func(fd uintptr) {
		innerErr = limitUnsent(fd, maxUnsent)
	})

	if innerErr != nil {
		err = innerErr
	}
	return
}
