package dialer

import (
	"time"

	"golang.org/x/sys/windows"
)

const tcpMaxRT = 5 // TCP_MAXRT, in seconds

func setTCPUserTimeout(fd uintptr, timeout time.Duration) error {
	return windows.SetsockoptInt(windows.Handle(fd), windows.IPPROTO_TCP, tcpMaxRT, int(timeout/time.Second))
}
