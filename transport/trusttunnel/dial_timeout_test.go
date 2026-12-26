package trusttunnel

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/stretchr/testify/require"
)

type silentServerDialer struct{ closed chan struct{} }

func (d *silentServerDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go func() { // accepts and reads, but never answers the handshake
		b := make([]byte, 1024)
		for {
			if _, err := server.Read(b); err != nil {
				d.closed <- struct{}{}
				return
			}
		}
	}()
	return client, nil
}

func (d *silentServerDialer) ListenPacket(context.Context, string, string, netip.AddrPort) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

// A dial outlives the stream that caused it and must not leave its connection behind.
func TestStuckDialEnds(t *testing.T) {
	old := dialTimeout
	dialTimeout = 200 * time.Millisecond
	defer func() { dialTimeout = old }()

	d := &silentServerDialer{closed: make(chan struct{}, 1)}
	client, err := NewClient(context.Background(), ClientOptions{
		Dialer: d, Server: "127.0.0.1:443", TLSConfig: &vmess.TLSConfig{Host: "example.com"},
	})
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = client.Dial(ctx, "example.com:80")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	select {
	case <-d.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("the connection is still open")
	}
}
