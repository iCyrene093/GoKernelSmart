//go:build !linux

package sockopt

import "time"

func unacknowledged(fd uintptr) time.Duration { return 0 }
