package sockopt

import "golang.org/x/sys/unix"

func isDetached(fd uintptr) (detached, known bool) {
	_, err := unix.GetsockoptString(int(fd), unix.SOL_SOCKET, unix.SO_BINDTODEVICE)
	detached = err == unix.ENODEV
	return detached, detached || err == nil
}
