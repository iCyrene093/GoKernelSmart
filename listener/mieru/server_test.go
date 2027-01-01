package mieru

import (
	"net"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/socks5"

	mierucommon "github.com/enfein/mieru/v3/apis/common"
	mieruconstant "github.com/enfein/mieru/v3/apis/constant"
	mierumodel "github.com/enfein/mieru/v3/apis/model"
	"github.com/stretchr/testify/require"
)

// session is one of several that share a connection, and thereby the address.
type session struct {
	net.Conn
}

func (session) RemoteAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1234}
}

func (session) UserName() string { return "user" }

type testTunnel struct {
	C.Tunnel
	packets chan C.UDPPacket
}

func (t testTunnel) HandleUDPPacket(packet C.UDPPacket, _ *C.Metadata) { t.packets <- packet }

func TestUDPSessionsAreSeparate(t *testing.T) {
	tunnel := testTunnel{packets: make(chan C.UDPPacket, 1)}
	associate := func() (send func() string) {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		go Handle(session{server}, tunnel, &mierumodel.Request{Command: mieruconstant.Socks5UDPAssociateCmd})
		var resp mierumodel.Response
		require.NoError(t, resp.ReadFromSocks5(client))
		pc := mierucommon.NewPacketOverStreamTunnel(client)
		return func() string {
			data, err := socks5.EncodeUDPPacket(socks5.ParseAddr("198.51.100.1:53"), []byte("hi"))
			require.NoError(t, err)
			_, err = pc.WriteTo(data, nil)
			require.NoError(t, err)
			return (<-tunnel.packets).LocalAddr().String()
		}
	}

	first, second := associate(), associate()
	key := first()
	require.NotEqual(t, key, second(), "replies would go to the wrong session")
	require.Equal(t, key, first(), "a session needs to keep its NAT entry")
}
