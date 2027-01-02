package sing_tun

import (
	"errors"
	"net"
	"strings"
	"time"

	L "github.com/metacubex/sing/common/logger"
)

// patientLogger slows down loops of the library that try again at once after an error and log
// each time: the accept loop of auto-redirect without file descriptors, and those that read from
// a device which another program removed. They filled the disk with the log.
type patientLogger struct{ L.ContextLogger }

func (l patientLogger) Error(args ...any) {
	l.ContextLogger.Error(args...)
	for _, arg := range args {
		if err, ok := arg.(error); ok {
			time.Sleep(patience(err))
		}
	}
}

func patience(err error) time.Duration {
	if opErr := (*net.OpError)(nil); errors.As(err, &opErr) && opErr.Op == "accept" {
		return 200 * time.Millisecond
	}
	// Go has no exported error for a file that the poller gave up.
	if strings.HasSuffix(err.Error(), "not pollable") {
		return time.Second
	}
	return 0
}
