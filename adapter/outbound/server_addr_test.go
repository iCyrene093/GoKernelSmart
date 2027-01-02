package outbound

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type recordingDialer struct {
	C.Dialer
	addresses []string
}

func (d *recordingDialer) DialContext(_ context.Context, _, address string) (net.Conn, error) {
	d.addresses = append(d.addresses, address)
	return nil, net.ErrClosed
}

func TestServerDialer(t *testing.T) {
	base := &recordingDialer{}
	_, _ = newServerDialer(base, "node.test", "").DialContext(context.Background(), "tcp", "192.0.2.1:443")
	_, _ = newServerDialer(base, "node.test", "").DialContext(context.Background(), "udp", "192.0.2.1:443")
	_, _ = newServerDialer(base, "192.0.2.2", "").DialContext(context.Background(), "tcp", "192.0.2.2:443")
	_, _ = newServerDialer(base, "node.test", "front").DialContext(context.Background(), "tcp", "192.0.2.1:443")
	require.Equal(t, []string{"node.test:443", "192.0.2.1:443", "192.0.2.2:443", "192.0.2.1:443"}, base.addresses)
}

// A new socket must go to another address of the server when this one is silent.
func TestRenewingConnNotesSilentAddress(t *testing.T) {
	defer resolver.ResetUnreachable()
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	first, err := net.Dial("udp", server.LocalAddr().String())
	require.NoError(t, err)
	silent, other := netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("127.0.0.2")
	order := make(chan []netip.Addr, 1)
	c := newRenewingConn(first, 1, func(ctx context.Context) (net.Conn, error) {
		order <- resolver.PreferReachable([]netip.Addr{silent, other})
		return nil, net.ErrClosed
	})
	defer c.Close()
	c.enable()
	_, err = c.Write([]byte("a"))
	require.NoError(t, err)
	c.renewAt.Store(time.Now().UnixNano())
	_, err = c.Write([]byte("a"))
	require.NoError(t, err)
	require.Equal(t, []netip.Addr{other, silent}, <-order)
}

func TestWireGuardSilentEndpoints(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	state := "private_key=0\npublic_key=1\nendpoint=192.0.2.1:51820\nlast_handshake_time_sec=999990\n" +
		"public_key=2\nendpoint=[2001:db8::1]:51820\nlast_handshake_time_sec=0\n" +
		"public_key=3\nlast_handshake_time_sec=0\n"
	require.Equal(t, []netip.AddrPort{netip.MustParseAddrPort("[2001:db8::1]:51820")}, wireGuardSilentEndpoints(state, now))
	with, without := wireGuardSessions(state, now)
	require.Equal(t, 1, with)
	require.Equal(t, 2, without)
}
