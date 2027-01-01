package webrtcobfs

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type readResult struct {
	data []byte
	err  error
}

func newTestClient(t *testing.T) (*ClientPacketConn, net.Addr) {
	t.Helper()
	serverConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	server := WrapServerPacketConnWithConfig(serverConn, ServerConfig{Strict: true, STUNSecrets: []string{"secret"}})
	t.Cleanup(func() { _ = server.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, err := server.ReadFrom(buf)
			if err != nil {
				return
			}
			_, _ = server.WriteTo(buf[:n], addr)
		}
	}()
	clientConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	client := WrapClientPacketConnWithConfig(clientConn, ClientConfig{STUNSecret: "secret"})
	t.Cleanup(func() { _ = client.Close() })
	return client, serverConn.LocalAddr()
}

func readAsync(c net.PacketConn) chan readResult {
	result := make(chan readResult, 1)
	go func() {
		buf := make([]byte, 2048)
		n, _, err := c.ReadFrom(buf)
		result <- readResult{buf[:n], err}
	}()
	time.Sleep(20 * time.Millisecond) // let it read first
	return result
}

func waitRead(t *testing.T, result chan readResult) readResult {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("ReadFrom doesn't return")
		return readResult{}
	}
}

// quic-go has its read loop running before it sends the first packet.
func TestClientReadBeforeHandshake(t *testing.T) {
	client, server := newTestClient(t)
	result := readAsync(client)
	_, err := client.WriteTo([]byte("ping"), server)
	require.NoError(t, err)
	r := waitRead(t, result)
	require.NoError(t, r.err)
	require.Equal(t, "ping", string(r.data))
}

// quic-go ends its read loop with a deadline in the past.
func TestClientReadDeadlineBeforeHandshake(t *testing.T) {
	requireTimeout := func(err error) {
		t.Helper()
		netErr, ok := err.(net.Error)
		require.True(t, ok, "%v", err)
		require.True(t, netErr.Timeout())
	}
	client, server := newTestClient(t)
	result := readAsync(client)
	require.NoError(t, client.SetReadDeadline(time.Now()))
	requireTimeout(waitRead(t, result).err)

	// it is still in effect after the handshake, which has deadlines of its own
	_, err := client.WriteTo([]byte("ping"), server)
	require.NoError(t, err)
	requireTimeout(waitRead(t, readAsync(client)).err)

	require.NoError(t, client.SetReadDeadline(time.Time{}))
	r := waitRead(t, readAsync(client))
	require.NoError(t, r.err)
	require.Equal(t, "ping", string(r.data))
}

func TestClientCloseBeforeHandshake(t *testing.T) {
	client, _ := newTestClient(t)
	result := readAsync(client)
	require.NoError(t, client.Close())
	require.ErrorIs(t, waitRead(t, result).err, net.ErrClosed)
}
