package outbound

import (
	"context"
	"net"
	"time"

	N "github.com/metacubex/mihomo/common/net"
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
	watch *pathWatch
}

func (d peerTimeoutDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	c, err := d.Dialer.DialContext(dialer.WithPeerTimeout(ctx, sharedPeerTimeout), network, address)
	if err != nil {
		return nil, err
	}
	return d.watch.watchMuxConn(c), nil
}

// patientDialer is for yamux, see N.PatientWriteConn.
type patientDialer struct{ C.Dialer }

func (d patientDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	c, err := d.Dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return N.NewPatientWriteConn(c, sharedPeerTimeout-10*time.Second), nil
}
