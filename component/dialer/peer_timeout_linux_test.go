package dialer

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestWithPeerTimeout(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	options := func(ctx context.Context) (timeoutMs, unsent int) {
		conn, err := DialContext(ctx, "tcp", l.Addr().String())
		require.NoError(t, err)
		defer conn.Close()
		raw, err := conn.(syscall.Conn).SyscallConn()
		require.NoError(t, err)
		require.NoError(t, raw.Control(func(fd uintptr) {
			timeoutMs, err = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
			require.NoError(t, err)
			unsent, err = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
		}))
		require.NoError(t, err)
		return
	}
	timeoutMs, unsent := options(context.Background())
	require.Equal(t, 0, timeoutMs)
	require.Equal(t, 0, unsent)
	timeoutMs, unsent = options(WithPeerTimeout(context.Background(), 30*time.Second))
	require.Equal(t, 30000, timeoutMs)
	require.Equal(t, 128*1024, unsent)
}
