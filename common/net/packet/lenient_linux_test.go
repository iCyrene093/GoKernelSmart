package packet

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/ipv4"
)

// An interface that was removed and made again has another index.
func TestLenientInterfaceGone(t *testing.T) {
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer peer.Close()
	udpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer udpConn.Close()
	conn := NewLenientPacketConn(udpConn).(*lenientUDPConn)

	oob := (&ipv4.ControlMessage{Src: net.IPv4(127, 0, 0, 1).To4(), IfIndex: 1 << 30}).Marshal()
	before := append([]byte(nil), oob...)
	_, _, err = udpConn.WriteMsgUDP([]byte("x"), oob, peer.LocalAddr().(*net.UDPAddr))
	require.Error(t, err)
	_, _, err = conn.WriteMsgUDP([]byte("a"), oob, peer.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	_, _, err = conn.WriteMsgUDPAddrPort([]byte("b"), oob, peer.LocalAddr().(*net.UDPAddr).AddrPort())
	require.NoError(t, err)
	require.Equal(t, before, oob)

	buf := make([]byte, 8)
	for _, want := range []string{"a", "b"} {
		n, err := peer.Read(buf)
		require.NoError(t, err)
		require.Equal(t, want, string(buf[:n]))
	}
}
