package dialer

import (
	"context"
	"net"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/common/sockopt"
	"github.com/metacubex/mihomo/log"
)

type peerTimeoutKey struct{}

// WithPeerTimeout makes the TCP connections dialed with the returned context fail
// when the peer didn't acknowledge data for about timeout.
//
// It is meant for connections that carry many streams and have no working
// liveness check of their own. The system otherwise keeps retransmitting for
// about 15 minutes, and every new stream is put on the dead connection that long.
// Don't use it for connections with a single stream, for them it only means less
// time to survive an interruption. A peer that doesn't read for that long counts
// as dead too.
//
// It also keeps the system from queueing much data, which all streams would wait for.
func WithPeerTimeout(ctx context.Context, timeout time.Duration) context.Context {
	return context.WithValue(ctx, peerTimeoutKey{}, timeout)
}

func setPeerTimeout(ctx context.Context, dialer *net.Dialer) {
	timeout, _ := ctx.Value(peerTimeoutKey{}).(time.Duration)
	if timeout <= 0 {
		return
	}
	addControlToDialer(dialer, func(_ context.Context, network, _ string, c syscall.RawConn) error {
		switch network {
		case "tcp", "tcp4", "tcp6":
		default:
			return nil
		}
		var err error
		if ctrlErr := c.Control(func(fd uintptr) { err = setTCPUserTimeout(fd, timeout) }); ctrlErr != nil {
			err = ctrlErr
		}
		if err != nil { // the connection works without it
			log.Debugln("[TCP] set peer timeout error: %s", err)
		}
		if err = sockopt.RawConnLimitUnsent(c); err != nil {
			log.Debugln("[TCP] limit unsent data error: %s", err)
		}
		return nil
	})
}
