package outbound

import (
	"context"
	"encoding/base64"
	"net"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/curve25519"
)

func newStartTestWireGuard(t *testing.T, port int, option WireGuardOption) *WireGuard {
	t.Helper()
	serverKey, clientKey := make([]byte, 32), make([]byte, 32)
	serverKey[1], clientKey[1] = 1, 2
	serverPublic, err := curve25519.X25519(serverKey, curve25519.Basepoint)
	require.NoError(t, err)
	option.Name, option.Ip, option.UDP, option.Workers = "wg", "10.9.0.2", true, 1
	option.PrivateKey = base64.StdEncoding.EncodeToString(clientKey)
	option.WireGuardPeerOption = WireGuardPeerOption{Server: "127.0.0.1", Port: port, PublicKey: base64.StdEncoding.EncodeToString(serverPublic)}
	w, err := NewWireGuard(option)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// The first packet starts the handshake, unless it is dropped as the device isn't up.
// Nothing sends a UDP packet again, so the server would never see anything.
func TestWireGuardKeepsFirstPacket(t *testing.T) {
	metadata := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("10.9.0.1"), DstPort: 53}
	for i := 0; i < 20; i++ {
		server, err := net.ListenPacket("udp4", "127.0.0.1:0")
		require.NoError(t, err)
		w := newStartTestWireGuard(t, server.LocalAddr().(*net.UDPAddr).Port, WireGuardOption{})
		pc, err := w.ListenPacketContext(context.Background(), metadata)
		require.NoError(t, err)
		_, err = pc.WriteTo([]byte("ping"), metadata.UDPAddr())
		require.NoError(t, err)

		require.NoError(t, server.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, _, err = server.ReadFrom(make([]byte, 2048))
		require.NoError(t, err, "start %d", i)
		_ = pc.Close()
		_ = w.Close()
		_ = server.Close()
	}
}

// stuckDialer is a path to the server that never answers.
type stuckDialer struct{}

func (stuckDialer) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stuckDialer) ListenPacket(ctx context.Context, _, _ string, _ netip.AddrPort) (net.PacketConn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The keepalive that is sent when the device comes up dials the server.
func TestWireGuardStartHonorsContext(t *testing.T) {
	w := newStartTestWireGuard(t, 1, WireGuardOption{
		BasicOption:         BasicOption{DialerForAPI: stuckDialer{}},
		PersistentKeepalive: 25,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := w.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: netip.MustParseAddr("10.9.0.1"), DstPort: 80})
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("the dial ignores its context")
	}
}
