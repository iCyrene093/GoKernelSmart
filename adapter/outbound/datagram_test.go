package outbound

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

// A datagram that can't be decoded must not end the session, and one whose payload
// is as large as the buffer of the reader must not get cut.
func TestShadowSocksPacketConnKeepsWorking(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	go func() {
		b := make([]byte, 2000)
		for {
			n, addr, err := server.ReadFrom(b)
			if err != nil {
				return
			}
			_, _ = server.WriteTo([]byte{0xff}, addr)
			_, _ = server.WriteTo(b[:n], addr) // the same format in both directions
		}
	}()

	ss, err := NewShadowSocks(ShadowSocksOption{Name: "ss", Server: "127.0.0.1", Port: server.LocalAddr().(*net.UDPAddr).Port, Cipher: "none", UDP: true})
	require.NoError(t, err)
	dst := netip.MustParseAddrPort("192.0.2.1:53")
	pc, err := ss.ListenPacketContext(context.Background(), &C.Metadata{NetWork: C.UDP, DstIP: dst.Addr(), DstPort: dst.Port()})
	require.NoError(t, err)
	defer pc.Close()

	read := func(p []byte) (int, net.Addr, error) {
		_ = pc.SetReadDeadline(time.Now().Add(2 * time.Second))
		return pc.ReadFrom(p)
	}
	for i := 0; i < 3; i++ {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 1452)
		_, err = pc.WriteTo(payload, net.UDPAddrFromAddrPort(dst))
		require.NoError(t, err)
		p := make([]byte, len(payload))
		n, addr, err := read(p)
		require.NoError(t, err)
		require.Equal(t, dst.String(), addr.String())
		require.Equal(t, payload, p[:n])

		_ = pc.SetReadDeadline(time.Now())
		_, _, err = pc.ReadFrom(p)
		require.Error(t, err)
	}

	time.AfterFunc(50*time.Millisecond, func() { _ = pc.Close() })
	_, _, err = read(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestDatagramDetached(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer pc.Close()
	socket := newDatagramSocket(pc, netip.MustParseAddr("127.0.0.1"))
	_, want := N.Detached(pc)
	_, known := N.Detached(NewPacketConn(newDatagramPacketConn(socket, socket), NewDirect()))
	require.Equal(t, want, known, "the socket is found")
}
