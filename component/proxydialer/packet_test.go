package proxydialer

import (
	"fmt"
	"io"
	"net"
	"testing"

	C "github.com/metacubex/mihomo/constant"

	jlsquic "github.com/metacubex/jls-quic-go"
	"github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

type fakePacketConn struct {
	C.PacketConn
	writeErr error
	put      int
}

func (c *fakePacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	return 0, nil, io.ErrShortBuffer
}

func (c *fakePacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	return []byte("payload"), func() { c.put++ }, &net.UDPAddr{Port: 1}, nil
}

func (c *fakePacketConn) WriteTo([]byte, net.Addr) (int, error) {
	return 0, c.writeErr
}

func TestPacketConnBehavesLikeSocket(t *testing.T) {
	fake := &fakePacketConn{}
	pc := packetConn{fake}

	p := make([]byte, 3)
	n, _, err := pc.ReadFrom(p)
	require.NoError(t, err)
	require.Equal(t, "pay", string(p[:n]))
	require.Equal(t, 1, fake.put)

	for _, tooLarge := range []error{&quic.DatagramTooLargeError{}, fmt.Errorf("wrapped: %w", &jlsquic.DatagramTooLargeError{})} {
		fake.writeErr = tooLarge
		n, err = pc.WriteTo(p, nil)
		require.NoError(t, err)
		require.Equal(t, 3, n)
	}
	fake.writeErr = net.ErrClosed
	_, err = pc.WriteTo(p, nil)
	require.ErrorIs(t, err, net.ErrClosed)
}
