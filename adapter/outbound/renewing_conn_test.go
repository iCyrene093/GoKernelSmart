package outbound

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRenewingConn(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	dials := 0
	dial := func(ctx context.Context) (net.Conn, error) {
		dials++
		return net.Dial("udp", server.LocalAddr().String())
	}
	first, err := dial(context.Background())
	require.NoError(t, err)
	c := newRenewingConn(first, 10, dial)
	require.NoError(t, c.SetReadBuffer(1<<16))
	defer c.Close()
	_, isSocket := net.Conn(renewingSocketConn{c}).(syscall.Conn)
	require.True(t, isSocket)

	received := make(chan string, 10)
	go func() {
		defer close(received)
		b := make([]byte, 100)
		for {
			n, err := c.Read(b)
			if err != nil {
				return
			}
			received <- string(b[:n])
		}
	}()
	write := func(data string) net.Addr {
		_, err := c.Write([]byte(data))
		require.NoError(t, err)
		b := make([]byte, 100)
		_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, from, err := server.ReadFrom(b)
		require.NoError(t, err)
		require.Equal(t, data, string(b[:n]))
		return from
	}
	overdue := func() { c.renewAt.Store(time.Now().UnixNano()) }

	write("0123456789")
	require.False(t, c.waiting.Load(), "not enabled")
	c.enable()
	write("keepalive")
	require.False(t, c.waiting.Load())

	from := write("0123456789")
	require.True(t, c.waiting.Load())
	require.Equal(t, 1, dials)
	_, err = server.WriteTo([]byte("answer"), from)
	require.NoError(t, err)
	require.Equal(t, "answer", <-received)
	require.False(t, c.waiting.Load())
	overdue()
	write("0123456789") // an answer came, so this starts a new wait
	require.Same(t, first, c.current())

	overdue()
	write("0123456789")
	require.Eventually(t, func() bool { return c.current() != first }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, dials)
	from2 := write("0123456789")
	require.NotEqual(t, from.String(), from2.String())
	_, err = server.WriteTo([]byte("again"), from2)
	require.NoError(t, err)
	require.Equal(t, "again", <-received, "the reader goes on")

	require.NoError(t, c.Close())
	_, open := <-received
	require.False(t, open)
	c.renew()
	require.Equal(t, 3, dials)
	require.ErrorIs(t, func() error { _, err := c.Write([]byte("x")); return err }(), net.ErrClosed)
}
