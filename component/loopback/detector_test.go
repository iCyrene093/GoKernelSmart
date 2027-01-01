package loopback

import (
	"net"
	"net/netip"
	"testing"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type dialedConn struct {
	C.Conn
	local, remote net.Addr
}

func (c dialedConn) LocalAddr() net.Addr  { return c.local }
func (c dialedConn) RemoteAddr() net.Addr { return c.remote }
func (c dialedConn) Close() error         { return nil }

func tcpAddr(s string) net.Addr { return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(s)) }

func TestConnFromTheSameAddress(t *testing.T) {
	l := &Detector{}
	from := func(typ C.Type, raw, in string) *C.Metadata {
		m := &C.Metadata{NetWork: C.TCP, Type: typ, Host: "sniffed.test", DstPort: 443}
		m.SrcIP, m.SrcPort = netip.MustParseAddr("192.0.2.1"), 40000
		if raw != "" {
			m.RawDstAddr = tcpAddr(raw)
		}
		if in != "" {
			a := netip.MustParseAddrPort(in)
			m.InIP, m.InPort = a.Addr(), a.Port()
		}
		return m
	}
	check := func(m *C.Metadata) bool { return l.CheckConn(m) == nil }

	require.True(t, check(from(C.REDIR, "", "")))
	a := l.NewConn(dialedConn{local: tcpAddr("192.0.2.1:40000"), remote: tcpAddr("198.51.100.1:443")})
	b := l.NewConn(dialedConn{local: tcpAddr("192.0.2.1:40000"), remote: tcpAddr("198.51.100.2:7890")})

	for _, typ := range []C.Type{C.REDIR, C.TPROXY, C.TUN, C.TUNNEL} {
		require.False(t, check(from(typ, "198.51.100.1:443", "127.0.0.1:7892")), "the dialed connection")
		require.False(t, check(from(typ, "", "127.0.0.1:7892")), "nothing is known")
		require.True(t, check(from(typ, "198.51.100.3:443", "127.0.0.1:7892")), "another connection")
		require.True(t, check(from(typ, "198.51.100.1:80", "127.0.0.1:7892")), "another connection")
	}
	for _, typ := range []C.Type{C.SOCKS5, C.HTTPS, C.HTTP, C.VMESS} {
		require.False(t, check(from(typ, "", "198.51.100.2:7890")), "dialed to the listener")
	}
	require.True(t, check(from(C.SOCKS5, "198.51.100.1:443", "192.0.2.1:7890")))
	require.False(t, check(from(C.HTTP, "", "127.0.0.1:7890")), "redirected to an HTTP listener")

	require.NoError(t, b.Close())
	require.True(t, check(from(C.SOCKS5, "", "198.51.100.2:7890")))
	require.False(t, check(from(C.REDIR, "198.51.100.1:443", "")), "the other one is still open")
	require.NoError(t, a.Close())
	require.True(t, check(from(C.REDIR, "198.51.100.1:443", "")))
	require.True(t, l.connMap.IsEmpty())

	// The peer may be unknown, as with TFO.
	a = l.NewConn(dialedConn{local: tcpAddr("192.0.2.1:40000"), remote: &net.TCPAddr{}})
	require.False(t, check(from(C.REDIR, "198.51.100.3:443", "127.0.0.1:7892")))
	require.NoError(t, a.Close())
}
