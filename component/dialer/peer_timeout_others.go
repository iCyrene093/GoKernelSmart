//go:build !linux && !darwin && !windows

package dialer

import "time"

func setTCPUserTimeout(uintptr, time.Duration) error { return nil }
