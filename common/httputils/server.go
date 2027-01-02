package httputils

import (
	"context"
	"net"
	"time"

	"github.com/metacubex/mihomo/common/contextutils"
	N "github.com/metacubex/mihomo/common/net"

	"github.com/metacubex/http"
)

// TunnelHTTP2Config is for servers whose requests are tunnels. By default, the window of a
// connection is as large as that of a stream: a single upload to a destination that stopped
// to read would block all others on the connection.
func TunnelHTTP2Config() *http.HTTP2Config {
	return &http.HTTP2Config{MaxReceiveBufferPerConnection: 16 << 20}
}

// TunnelConnContext is the ConnContext of such a server. Many tunnels share a connection, and a
// new one would wait for all that the system took from a download.
func TunnelConnContext(ctx context.Context, conn net.Conn) context.Context {
	N.LimitUnsent(conn)
	return ctx
}

// drainTimeout is how long a tunnel can still deliver what it got before the client left.
const drainTimeout = 30 * time.Second

// ReleaseBody gives the window that unread data of a request takes back to the connection
// when the client canceled the request, even if the handler is blocked and does not get to
// know that. stop must be called before the handler returns.
func ReleaseBody(request *http.Request) (stop func()) {
	return releaseBody(request, drainTimeout)
}

func releaseBody(request *http.Request, timeout time.Duration) (stop func()) {
	done := make(chan struct{})
	cancel := contextutils.AfterFunc(request.Context(), func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			_ = request.Body.Close()
		}
	})
	return func() {
		cancel()
		close(done)
	}
}
