package outbound

import (
	"context"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/trie"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/socks5"

	"github.com/stretchr/testify/require"
)

// The server tells no address for UDP, so it is the one of the TCP connection, and not
// any address of the server's domain.
func TestSocks5UDPKeepsServerAddress(t *testing.T) {
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer udp.Close()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer tcp.Close()
	go func() {
		for {
			conn, err := tcp.Accept()
			if err != nil {
				return
			}
			go func() {
				buf := make([]byte, 256)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte{5, 0})
				_, _ = conn.Read(buf)
				port := udp.LocalAddr().(*net.UDPAddr).Port
				_, _ = conn.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, byte(port >> 8), byte(port)})
				_, _ = conn.Read(buf)
				_ = conn.Close()
			}()
		}
	}()

	value, err := resolver.NewHostValue([]string{"127.0.0.1", "127.0.0.2"}) // nothing listens on the second one
	require.NoError(t, err)
	tree := trie.New[resolver.HostValue]()
	require.NoError(t, tree.Insert("socks.test", value))
	hosts := resolver.DefaultHosts
	resolver.DefaultHosts = resolver.NewHosts(tree)
	defer func() {
		resolver.DefaultHosts = hosts
		resolver.ResetUnreachable()
	}()

	_, port, _ := net.SplitHostPort(tcp.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	proxy, err := NewSocks5(Socks5Option{Name: "socks", Server: "socks.test", Port: portNumber, UDP: true})
	require.NoError(t, err)
	defer proxy.Close()
	target := netip.MustParseAddrPort("192.0.2.1:53")
	buf := make([]byte, 256)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		pc, err := proxy.ListenPacketContext(ctx, &C.Metadata{NetWork: C.UDP, DstIP: target.Addr(), DstPort: target.Port()})
		cancel()
		require.NoError(t, err)
		_, err = pc.WriteTo([]byte("a"), net.UDPAddrFromAddrPort(target))
		require.NoError(t, err)
		_ = udp.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := udp.ReadFrom(buf)
		require.NoError(t, err)
		addr, payload, err := socks5.DecodeUDPPacket(buf[:n])
		require.NoError(t, err)
		require.Equal(t, target.String(), addr.String())
		require.Equal(t, "a", string(payload))
		_ = pc.Close()
	}
}
