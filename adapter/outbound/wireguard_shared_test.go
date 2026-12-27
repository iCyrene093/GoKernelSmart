package outbound

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	wgconn "github.com/metacubex/wireguard-go/conn"
	"github.com/metacubex/wireguard-go/device"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/curve25519"
)

func TestSharedWireGuardTakesOverTunnel(t *testing.T) {
	serverKey, clientKey := make([]byte, 32), make([]byte, 32)
	serverKey[1], clientKey[1] = 1, 2
	serverPublic, err := curve25519.X25519(serverKey, curve25519.Basepoint)
	require.NoError(t, err)
	clientPublic, err := curve25519.X25519(clientKey, curve25519.Basepoint)
	require.NoError(t, err)

	// a server that echoes TCP
	probe, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := probe.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, probe.Close())
	stack, err := newIPStack(IPStackOption{Mode: ipStackMips}, []netip.Prefix{netip.MustParsePrefix("10.9.0.1/32")}, 1408)
	require.NoError(t, err)
	tunDevice, err := newWireguardDevice(stack)
	require.NoError(t, err)
	server := device.NewDevice(tunDevice, wgconn.NewDefaultBind(), device.NewLogger(device.LogLevelSilent, ""), 1)
	defer server.Close()
	require.NoError(t, server.IpcSet(fmt.Sprintf("private_key=%s\nlisten_port=%d\npublic_key=%s\nallowed_ip=10.9.0.2/32\n", hex.EncodeToString(serverKey), port, hex.EncodeToString(clientPublic))))
	require.NoError(t, tunDevice.Start())
	listener, err := stack.ListenTCP(context.Background(), "tcp", netip.MustParseAddrPort("10.9.0.1:80"))
	require.NoError(t, err)
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c) }()
		}
	}()

	newAdapter := func(config string) *sharedWireGuard {
		w, err := NewWireGuard(WireGuardOption{
			Name: "wg", Ip: "10.9.0.2", UDP: true, Workers: 1,
			PrivateKey:          base64.StdEncoding.EncodeToString(clientKey),
			WireGuardPeerOption: WireGuardPeerOption{Server: "127.0.0.1", Port: port, PublicKey: base64.StdEncoding.EncodeToString(serverPublic)},
		})
		require.NoError(t, err)
		return NewSharedWireGuard(w, config).(*sharedWireGuard)
	}
	dial := func(s *sharedWireGuard) C.Conn {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := s.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: netip.MustParseAddr("10.9.0.1"), DstPort: 80})
		require.NoError(t, err)
		return c
	}
	echo := func(c net.Conn) {
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		_, err := c.Write([]byte("ping"))
		require.NoError(t, err)
		b := make([]byte, 4)
		_, err = io.ReadFull(c, b)
		require.NoError(t, err)
		require.Equal(t, "ping", string(b))
	}

	first, second := newAdapter(t.Name()), newAdapter(t.Name())
	c1 := dial(first)
	echo(c1)
	c2 := dial(second)
	require.Same(t, first.current(), second.current())
	for i := 0; i < 3; i++ {
		echo(c1)
		echo(c2)
	}

	// the tunnel outlives the adapter it was made by
	require.NoError(t, first.Close())
	echo(c2)
	echo(c1)
	require.NoError(t, second.Close())
	require.Error(t, second.current().runCtx.Err())
	wireGuardTunnels.Lock()
	require.NotContains(t, wireGuardTunnels.byConfig, t.Name())
	wireGuardTunnels.Unlock()

	// other options, or no session, make another tunnel
	third, fourth, fifth := newAdapter(t.Name()+"3"), newAdapter(t.Name()+"4"), newAdapter(t.Name()+"4")
	require.NotSame(t, third.current(), fourth.current())
	require.NotSame(t, fourth.current(), fifth.current())
	require.NoError(t, fourth.Close())
	wireGuardTunnels.Lock()
	require.Same(t, fifth.tunnel, wireGuardTunnels.byConfig[t.Name()+"4"])
	wireGuardTunnels.Unlock()
	require.NoError(t, third.Close())
	require.NoError(t, fifth.Close())
}
