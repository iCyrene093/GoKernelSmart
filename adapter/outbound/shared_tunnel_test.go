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

	"github.com/metacubex/mihomo/component/dialer"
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
	require.NoError(t, server.Up()) // the start does it too, but later: the first handshake would be lost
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

	newAdapter := func(config string) *sharedTunnelAdapter {
		w, err := NewWireGuard(WireGuardOption{
			Name: "wg", Ip: "10.9.0.2", UDP: true, Workers: 1,
			PrivateKey:          base64.StdEncoding.EncodeToString(clientKey),
			WireGuardPeerOption: WireGuardPeerOption{Server: "127.0.0.1", Port: port, PublicKey: base64.StdEncoding.EncodeToString(serverPublic)},
		})
		require.NoError(t, err)
		return NewSharedTunnelAdapter(w, config).(*sharedTunnelAdapter)
	}
	dial := func(s *sharedTunnelAdapter) C.Conn {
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
	require.False(t, second.current().usable())
	require.Nil(t, acquireSharedTunnel(t.Name()))

	// without a session there is nothing to take over
	third, fourth := newAdapter(t.Name()), newAdapter(t.Name())
	require.NotSame(t, third.current(), fourth.current())
	require.NoError(t, third.Close())
	require.NoError(t, fourth.Close())
	require.Nil(t, acquireSharedTunnel(t.Name()))
}

type fakeIdentified struct {
	*fakeTunnel
	id string
}

func (f fakeIdentified) identity() string { return f.id }

func TestSharedTunnelReplacesFormerConfig(t *testing.T) {
	make := func(name, id, config string) (*fakeTunnel, *sharedTunnelAdapter) {
		f := &fakeTunnel{Base: NewBase(BaseOption{Name: name})}
		return f, NewSharedTunnelAdapter(fakeIdentified{f, id}, t.Name()+config).(*sharedTunnelAdapter)
	}
	f1, s1 := make("a", "id", "1")
	other, s2 := make("b", "id", "2")
	s1.current()
	s2.current()
	require.False(t, f1.closed, "another proxy with the same key")

	changed, s3 := make("a", "id", "3")
	require.False(t, f1.closed, "not used yet")
	s3.current()
	require.True(t, f1.closed)
	require.False(t, other.closed)

	back, s4 := make("a", "id", "1") // to the former configuration
	require.Same(t, back, s4.current().tunnelAdapter.(fakeIdentified).fakeTunnel)
	require.True(t, changed.closed)

	moved, s5 := make("a", "other server", "5")
	s5.current()
	require.False(t, back.closed)
	for _, s := range []*sharedTunnelAdapter{s1, s2, s3, s4, s5} {
		require.NoError(t, s.Close())
	}
	require.True(t, back.closed && moved.closed && other.closed)
	require.Empty(t, sharedTunnels.live)
}

type fakeTunnel struct {
	*Base
	broken, closed bool
	dialerProxy    string
	current        func() tunnelAdapter
}

func (f *fakeTunnel) usable() bool                                  { return !f.broken }
func (f *fakeTunnel) follow(current func() tunnelAdapter)           { f.current = current }
func (f *fakeTunnel) ProxyInfo() C.ProxyInfo                        { return C.ProxyInfo{DialerProxy: f.dialerProxy} }
func (f *fakeTunnel) Close() error                                  { f.closed = true; return nil }
func (f *fakeTunnel) ResolveUDP(context.Context, *C.Metadata) error { return nil }
func (f *fakeTunnel) DialContext(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
	return nil, ctx.Err()
}

func TestSharedTunnelAdapter(t *testing.T) {
	newPair := func() (*fakeTunnel, *sharedTunnelAdapter) {
		f := &fakeTunnel{Base: NewBase(BaseOption{Name: "fake"})}
		return f, NewSharedTunnelAdapter(f, t.Name()).(*sharedTunnelAdapter)
	}
	uses := func(s *sharedTunnelAdapter, f *fakeTunnel) {
		t.Helper()
		require.Same(t, tunnelAdapter(f), s.current().tunnelAdapter)
	}

	// one that isn't used yet keeps the tunnel, too
	f1, s1 := newPair()
	uses(s1, f1)
	f2, s2 := newPair()
	require.NoError(t, s1.Close())
	require.False(t, f1.closed)
	require.Same(t, tunnelAdapter(f1), f2.current())
	uses(s2, f1)
	require.NoError(t, s2.Close())
	require.True(t, f1.closed)
	require.True(t, f2.closed)

	// one that is never used
	f1, s1 = newPair()
	uses(s1, f1)
	f2, s2 = newPair()
	require.NoError(t, s2.Close())
	require.True(t, f2.closed)
	require.False(t, f1.closed)

	// not usable anymore
	expired, cancel := context.WithDeadline(context.Background(), time.Now())
	defer cancel()
	for i := 0; i < sharedTunnelMaxTimeouts; i++ {
		_, err := s1.DialContext(expired, nil)
		require.Error(t, err)
	}
	f2, s2 = newPair()
	uses(s2, f2)
	uses(s1, f1)
	f2.broken = true
	f3, s3 := newPair()
	uses(s3, f3)

	// made with other settings, and it can't replace its sockets
	oldMark := dialer.DefaultRoutingMark.Load()
	defer dialer.DefaultRoutingMark.Store(oldMark)
	dialer.DefaultRoutingMark.Store(oldMark + 1)
	f4, s4 := newPair()
	uses(s4, f4)
	f4.dialerProxy = "front"
	f5, s5 := newPair()
	uses(s5, f5)

	for _, s := range []*sharedTunnelAdapter{s1, s2, s3, s4, s5} {
		require.NoError(t, s.Close())
		require.NoError(t, s.Close())
	}
	for _, f := range []*fakeTunnel{f1, f2, f3, f4, f5} {
		require.True(t, f.closed)
	}
	require.Nil(t, acquireSharedTunnel(t.Name()))
}
