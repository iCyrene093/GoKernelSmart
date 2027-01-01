package mptcp

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrack(t *testing.T) {
	var lc net.ListenConfig
	SetNetListenConfig(&lc, true)
	l, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()

	dial := func(open bool) net.Conn {
		var dialer net.Dialer
		SetNetDialer(&dialer, open)
		conn, err := dialer.Dial("tcp", l.Addr().String())
		require.NoError(t, err)
		Track(conn)
		return conn
	}
	for _, open := range []bool{true, false} {
		conn := dial(open)
		local := conn.LocalAddr().(*net.TCPAddr).AddrPort()
		require.Contains(t, dialed.conns, local)
		require.False(t, HasOtherPath(local), "the only path")
		_, isOpen := otherPaths(conn.(*net.TCPConn))
		require.True(t, isOpen)
		_ = conn.Close()
		_, isOpen = otherPaths(conn.(*net.TCPConn))
		require.False(t, isOpen)
	}

	for i := 0; i < 1000; i++ {
		_ = dial(i%2 == 0).Close()
	}
	require.LessOrEqual(t, len(dialed.conns), 65, "closed connections must be forgotten")
}
