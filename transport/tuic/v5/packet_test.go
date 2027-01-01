package v5

import (
	"bytes"
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/transport/tuic/types"
	"github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

func TestPacketBytesLen(t *testing.T) {
	packet := NewPacket(1, 2, 1, 0, 3, NewAddressAddrPort(netip.MustParseAddrPort("1.2.3.4:5")), []byte("abc"))
	buf := &bytes.Buffer{}
	require.NoError(t, packet.WriteTo(buf))
	require.Equal(t, buf.Len(), packet.BytesLen())
}

// Packets that arrive at the same time, each in a stream of its own, must not
// get mixed up.
func TestQUICRelayManyPackets(t *testing.T) {
	client, server := streamPair(t)
	c := handoverClient(client)
	c.UdpRelayMode = types.QUIC
	pc, err := c.ListenPacket(context.Background(), nil)
	require.NoError(t, err)
	defer pc.Close()
	go c.handleUniStream(client, c.udpInputMap)

	const count = 2000
	data := make([]byte, 1000)
	addr := NewAddressAddrPort(netip.MustParseAddrPort("1.2.3.4:5"))
	connId := pc.(*quicStreamPacketConn).connId
	go func() {
		for i := 0; i < count; i++ {
			stream, err := server.OpenUniStreamSync(context.Background())
			if err != nil {
				return
			}
			buf := &bytes.Buffer{}
			_ = NewPacket(connId, uint16(i), 1, 0, uint16(len(data)), addr, data).WriteTo(buf)
			_, _ = stream.Write(buf.Bytes())
			_ = stream.Close()
		}
	}()
	require.NoError(t, pc.SetReadDeadline(time.Now().Add(10*time.Second)))
	buf := make([]byte, 2000)
	for i := 0; i < count; i++ {
		n, from, err := pc.ReadFrom(buf)
		require.NoError(t, err, "packet %d", i)
		require.True(t, bytes.Equal(data, buf[:n]), "packet %d", i)
		require.Equal(t, "1.2.3.4:5", from.String())
	}
}

// streamPair returns both ends of a connection.
func streamPair(t *testing.T) (client, server *quic.Conn) {
	accepted := make(chan *quic.Conn, 2)
	client, _ = loopbackPairAccept(t, func(conn *quic.Conn) { accepted <- conn })
	return client, <-accepted
}
