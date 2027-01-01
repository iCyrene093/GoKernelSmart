package net

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestLimitUnsent(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	conn, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	LimitUnsent(NewPatientWriteConn(NewBufferedConn(conn), 0))
	raw, err := conn.(*net.TCPConn).SyscallConn()
	require.NoError(t, err)
	unsent := 0
	require.NoError(t, raw.Control(func(fd uintptr) {
		unsent, err = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
	}))
	require.NoError(t, err)
	require.Equal(t, 128*1024, unsent)

	pipe, _ := net.Pipe()
	LimitUnsent(pipe) // does nothing
}
