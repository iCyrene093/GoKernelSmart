package proxydialer

import (
	"errors"
	"net"

	C "github.com/metacubex/mihomo/constant"

	jlsquic "github.com/metacubex/jls-quic-go"
	"github.com/metacubex/quic-go"
)

// packetConn behaves like a socket for the protocol that runs on top of a proxy.
// QUIC closes a connection, with all of its streams, on any error it doesn't expect
// from one.
type packetConn struct {
	C.PacketConn
}

// ReadFrom cuts what doesn't fit in p. Some proxies return an error for that, or
// need room in p for more than the payload.
func (c packetConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	data, put, addr, err := c.PacketConn.WaitReadFrom()
	if err != nil {
		return 0, nil, err
	}
	n = copy(p, data)
	if put != nil {
		put()
	}
	return n, addr, nil
}

// WriteTo drops a packet that is too large for the proxy, as a network does.
func (c packetConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	n, err = c.PacketConn.WriteTo(p, addr)
	if err != nil && isTooLarge(err) {
		return len(p), nil
	}
	return n, err
}

func isTooLarge(err error) bool {
	var quicErr *quic.DatagramTooLargeError
	var jlsErr *jlsquic.DatagramTooLargeError
	return errors.As(err, &quicErr) || errors.As(err, &jlsErr)
}
