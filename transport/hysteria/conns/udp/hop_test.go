package udp

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type testDialer struct {
	mu    sync.Mutex
	conns []net.PacketConn
}

func (d *testDialer) ListenPacket(net.Addr) (net.PacketConn, error) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err == nil {
		d.mu.Lock()
		d.conns = append(d.conns, pc)
		d.mu.Unlock()
	}
	return pc, err
}

func (d *testDialer) Context() context.Context { return context.Background() }

func (d *testDialer) RemoteAddr(host string) (net.Addr, error) {
	return net.ResolveUDPAddr("udp", host)
}

// A socket is closed when its interface is gone. The connection goes on with another one.
func TestHopLostSocket(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	_, port, _ := net.SplitHostPort(server.LocalAddr().String())

	d := &testDialer{}
	conn, err := NewObfsUDPHopClientPacketConn(server.LocalAddr().String(), port, time.Hour, nil, d)
	require.NoError(t, err)
	defer conn.Close()
	_ = d.conns[0].Close()

	buf := make([]byte, 16)
	require.Eventually(t, func() bool {
		_, err := conn.WriteTo([]byte("x"), nil)
		require.NoError(t, err)
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
		n, _, _ := server.ReadFrom(buf)
		return n == 1
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, conn.Close())
	_, err = conn.WriteTo([]byte("x"), nil)
	require.ErrorIs(t, err, net.ErrClosed)
}
