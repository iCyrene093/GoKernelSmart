package outbound

import (
	"context"
	"net"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
)

const (
	// muxPeerTimeout is for multiplexed connections with flow control per stream,
	// where the peer always keeps reading.
	muxPeerTimeout = 30 * time.Second
	// sharedPeerTimeout is for those where one slow stream can stop the peer from
	// reading the connection for a while.
	sharedPeerTimeout = 60 * time.Second
)

// peerTimeoutDialer dials the connections that a multiplexer shares between its
// streams.
type peerTimeoutDialer struct {
	C.Dialer
}

func (d peerTimeoutDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.Dialer.DialContext(dialer.WithPeerTimeout(ctx, sharedPeerTimeout), network, address)
}
