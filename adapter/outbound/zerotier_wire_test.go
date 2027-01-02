//go:build !no_zerotier

package outbound

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	ZT "github.com/metacubex/zerotier-go"
	ZTTransport "github.com/metacubex/zerotier-go/transport"
	"github.com/stretchr/testify/require"
)

type zeroTierTestPacket struct {
	socket int64
	remote netip.AddrPort
	data   []byte
}

func newTestZeroTierWire(t *testing.T, config ZTTransport.Config) (*zeroTierWire, *[]zeroTierTestPacket) {
	config.Dialer = ZTTransport.NetDialer{}
	config.SharedUDP = true
	w, _, err := newZeroTierWire("test", config, false)
	require.NoError(t, err)
	packets := new([]zeroTierTestPacket)
	w.transport = ZT.WireSenderFunc(func(localSocket int64, remote netip.AddrPort, packet []byte) error {
		*packets = append(*packets, zeroTierTestPacket{localSocket, remote, append([]byte(nil), packet...)})
		return nil
	})
	return w, packets
}

func newTestZeroTierNode(t *testing.T, sender ZT.WireSender) *ZT.Node {
	node, err := ZT.NewNode(ZT.NodeConfig{Store: ZT.NewMemoryStore(), Sender: sender})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func TestZeroTierWireSilentPath(t *testing.T) {
	w, packets := newTestZeroTierWire(t, ZTTransport.Config{})
	us, them, root := newTestZeroTierNode(t, w).Identity(), newTestZeroTierNode(t, w).Identity(), newTestZeroTierNode(t, w).Identity()
	*packets = nil
	rootAddress, peerAddress := netip.MustParseAddrPort("192.0.2.1:9993"), netip.MustParseAddrPort("192.0.2.2:9993")
	w.setRoots([]ZT.WorldRoot{{Identity: root, Endpoints: []netip.AddrPort{rootAddress}}})

	key, err := us.Agree(them)
	require.NoError(t, err)
	packet, err := ZT.NewPacket(them.Address(), us.Address(), ZT.VerbFrame)
	require.NoError(t, err)
	require.NoError(t, packet.Armor(key[:], true))
	hello, err := newZeroTierHello(us, them, key[:], false, time.Now())
	require.NoError(t, err)
	require.False(t, isZeroTierHello(packet.Bytes()))
	require.True(t, isZeroTierHello(hello))

	require.NoError(t, w.Send(2, rootAddress, packet.Bytes()))
	w.received(rootAddress, nil)
	require.NoError(t, w.Send(0, peerAddress, packet.Bytes()))
	require.Len(t, *packets, 2)
	require.Equal(t, them.Address(), w.paths[peerAddress].node)

	w.paths[peerAddress].waiting = time.Now().Add(-zeroTierPathSilence)
	*packets = nil
	require.NoError(t, w.Send(0, peerAddress, packet.Bytes()))
	require.NoError(t, w.Send(0, peerAddress, hello))
	require.Equal(t, []zeroTierTestPacket{{0, peerAddress, packet.Bytes()}, {2, rootAddress, packet.Bytes()}, {0, peerAddress, hello}}, *packets)

	w.received(peerAddress, nil)
	*packets = nil
	require.NoError(t, w.Send(0, peerAddress, packet.Bytes()))
	require.Len(t, *packets, 1)
}

func TestZeroTierWireCheck(t *testing.T) {
	w, packets := newTestZeroTierWire(t, ZTTransport.Config{TCPFallbackMode: ZTTransport.TCPFallbackDisabled})
	var answers [][]byte
	rootAddress := netip.MustParseAddrPort("192.0.2.1:9993")
	us := newTestZeroTierNode(t, w)
	root := newTestZeroTierNode(t, ZT.WireSenderFunc(func(_ int64, _ netip.AddrPort, packet []byte) error {
		answers = append(answers, append([]byte(nil), packet...))
		return nil
	}))
	w.setRoots([]ZT.WorldRoot{{Identity: root.Identity(), Endpoints: []netip.AddrPort{rootAddress}}})

	now := time.Now()
	hello := make([]byte, ZT.PacketMinSize)
	require.NoError(t, w.Send(ZT.AnyLocalSocket, rootAddress, hello))
	check, replace := w.state(now)
	require.False(t, check || replace)
	w.paths[rootAddress].waiting = now.Add(-zeroTierPathSilence)
	check, replace = w.state(now)
	require.True(t, check)
	require.False(t, replace)

	// Something that arrives is no answer.
	w.received(rootAddress, hello)
	check, _ = w.state(now.Add(time.Second))
	require.True(t, check)
	check, replace = w.state(now.Add(zeroTierDeadAfter))
	require.True(t, check && replace)
	check, replace = w.state(now.Add(2 * zeroTierDeadAfter))
	require.True(t, check)
	require.False(t, replace)
	_, replace = w.state(now.Add(3 * zeroTierDeadAfter))
	require.True(t, replace)

	// A root that knows nothing about us answers.
	*packets = nil
	w.check(us, time.Now())
	require.Len(t, *packets, 1)
	require.Equal(t, rootAddress, (*packets)[0].remote)
	require.NoError(t, root.ProcessWirePacket(0, netip.MustParseAddrPort("192.0.2.9:1234"), (*packets)[0].data, time.Now()))
	require.NotEmpty(t, answers)
	for _, answer := range answers {
		w.received(rootAddress, answer)
	}
	require.True(t, w.checking.IsZero())
	require.False(t, w.lastAnswer().IsZero())
	require.Equal(t, zeroTierDeadAfter, w.deadAfter)
	identity, known := root.PeerIdentity(us.Address())
	require.True(t, known)
	require.Equal(t, us.Identity().PublicKey(), identity.PublicKey())
}

func TestZeroTierWirePause(t *testing.T) {
	w, _ := newTestZeroTierWire(t, ZTTransport.Config{})
	now := time.Now()
	require.False(t, w.paused(now))
	w.waiting = now.Add(-time.Minute)
	require.False(t, w.paused(now))
	paused := 0
	for i := 1; i <= 100; i++ {
		if w.paused(now.Add(time.Duration(i) * 100 * time.Millisecond)) {
			paused++
		}
	}
	require.InDelta(t, 50, paused, 2)
}

func TestZeroTierSocketReplace(t *testing.T) {
	w, _ := newTestZeroTierWire(t, ZTTransport.Config{})
	pc, err := w.ListenPacket(context.Background(), "udp4", "127.0.0.1:0", netip.AddrPort{})
	require.NoError(t, err)
	defer pc.Close()
	before := pc.LocalAddr().String()
	read := make(chan string, 1)
	go func() {
		b := make([]byte, 100)
		n, _, err := pc.ReadFrom(b)
		if err != nil {
			read <- err.Error()
			return
		}
		read <- string(b[:n])
	}()
	w.replaceSockets(context.Background())
	after := pc.LocalAddr().String()
	require.NotEqual(t, before, after)
	conn, err := net.Dial("udp4", after)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("hello"))
	require.NoError(t, err)
	select {
	case got := <-read:
		require.Equal(t, "hello", got)
	case <-time.After(5 * time.Second):
		t.Fatal("nothing read")
	}

	// A configured port stays, the transport opens the socket again.
	w.fixed[1] = pc.LocalAddr().(*net.UDPAddr).Port
	w.replaceSockets(context.Background())
	_, _, err = pc.ReadFrom(make([]byte, 100))
	require.ErrorIs(t, err, net.ErrClosed)
}
