//go:build !linux

package sockopt

func isDetached(fd uintptr) (detached, known bool) { return false, false }
