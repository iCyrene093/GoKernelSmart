package outbound

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/iface"

	M "github.com/metacubex/sing/common/metadata"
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
	require.Eventually(t, func() bool { return c.current() != first && !c.renewing.Load() }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, dials)
	from2 := write("0123456789")
	require.NotEqual(t, from.String(), from2.String())
	_, err = server.WriteTo([]byte("again"), from2)
	require.NoError(t, err)
	require.Equal(t, "again", <-received, "the reader goes on")

	iface.NotifyChange()
	second := c.current()
	write("keepalive")
	require.Same(t, second, c.current())
	write("0123456789")
	require.Eventually(t, func() bool { return c.current() != second && !c.renewing.Load() }, 5*time.Second, 10*time.Millisecond, "the network changed")
	require.Equal(t, 3, dials)
	third := c.current()
	write("0123456789")
	require.Same(t, third, c.current())
	overdue()
	write("0123456789")
	require.Eventually(t, func() bool { return c.current() != third && !c.renewing.Load() }, 5*time.Second, 10*time.Millisecond, "still no answer")
	require.Equal(t, 4, dials)

	require.NoError(t, c.Close())
	_, open := <-received
	require.False(t, open)
	c.renew(renewAfter)
	require.Equal(t, 5, dials)
	require.ErrorIs(t, func() error { _, err := c.Write([]byte("x")); return err }(), net.ErrClosed)
}

type deadlineDialer struct{ t *testing.T }

func (d deadlineDialer) check(ctx context.Context) {
	deadline, ok := ctx.Deadline()
	require.True(d.t, ok)
	require.LessOrEqual(d.t, time.Until(deadline), renewDialTimeout)
}

func (d deadlineDialer) DialContext(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
	d.check(ctx)
	return nil, net.ErrClosed
}

func (d deadlineDialer) ListenPacket(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
	d.check(ctx)
	return nil, net.ErrClosed
}

// A device holds a lock while it dials, and its context has no deadline.
func TestRenewingDialerLimitsDial(t *testing.T) {
	d := renewingDialer{Dialer: deadlineDialer{t}}
	_, err := d.DialContext(context.Background(), "udp", M.Socksaddr{})
	require.ErrorIs(t, err, net.ErrClosed)
	_, err = d.ListenPacket(context.Background(), M.Socksaddr{})
	require.ErrorIs(t, err, net.ErrClosed)
}
