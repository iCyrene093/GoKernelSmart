package httputils

import (
	"context"
	"net"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
)

// NetAddr may be read while a transport, which dials in the background, still sets it.
type NetAddr struct {
	remoteAddr atomic.TypedValue[net.Addr]
	localAddr  atomic.TypedValue[net.Addr]
}

func (addr *NetAddr) RemoteAddr() net.Addr {
	return addr.remoteAddr.Load()
}

func (addr *NetAddr) LocalAddr() net.Addr {
	return addr.localAddr.Load()
}

func SetAddrFromRequest(addr *NetAddr, request *http.Request) {
	if request.RemoteAddr != "" {
		metadata := C.Metadata{}
		if err := metadata.SetRemoteAddress(request.RemoteAddr); err == nil {
			addr.remoteAddr.Store(net.TCPAddrFromAddrPort(metadata.AddrPort()))
		}
	}
	if netAddr, ok := request.Context().Value(http.LocalAddrContextKey).(net.Addr); ok {
		addr.localAddr.Store(netAddr)
	}
}

func NewAddrContext(addr *NetAddr, ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(connInfo httptrace.GotConnInfo) {
			addr.localAddr.Store(connInfo.Conn.LocalAddr())
			addr.remoteAddr.Store(connInfo.Conn.RemoteAddr())
		},
	})
}
