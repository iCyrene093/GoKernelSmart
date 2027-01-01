package net

import (
	"bytes"
	"crypto/rand"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func tcpPair(t *testing.T) (client, server net.Conn) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	client, err = net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	server, err = l.Accept()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func openFiles(t *testing.T) int {
	files, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	return len(files)
}

func relayed(t *testing.T) (client, server net.Conn) {
	client, in := tcpPair(t)
	out, server := tcpPair(t)
	go Relay(in, out)
	return client, server
}

func exchange(t *testing.T, from, to net.Conn, data []byte) {
	go func() { _, _ = from.Write(data) }()
	got := make([]byte, len(data))
	_ = to.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err := io.ReadFull(to, got)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, got))
}

func TestRelayHoldsNoPipesWhileIdle(t *testing.T) {
	const count = 100
	data := make([]byte, 3<<20)
	_, _ = rand.Read(data)
	before := openFiles(t)
	for i := 0; i < count; i++ {
		client, server := relayed(t)
		exchange(t, client, server, data[:1000])
		exchange(t, server, client, data[:1000])
	}
	require.LessOrEqual(t, openFiles(t), before+4*count+2*sparePipes)

	client, server := relayed(t)
	exchange(t, client, server, data)
	exchange(t, server, client, data)
	// The end of one direction leaves the other one alone.
	require.NoError(t, client.(*net.TCPConn).CloseWrite())
	_, err := server.Read(make([]byte, 1))
	require.Equal(t, io.EOF, err)
	exchange(t, server, client, data)
	require.NoError(t, server.Close())
	_, err = client.Read(make([]byte, 1))
	require.Equal(t, io.EOF, err)
}

func TestRelayWithoutFilesLeft(t *testing.T) {
	data := make([]byte, 1<<20)
	_, _ = rand.Read(data)
	client, server := relayed(t)
	exchange(t, client, server, data)

	for len(splicePipes) > 0 {
		(<-splicePipes).close()
	}
	var limit unix.Rlimit
	require.NoError(t, unix.Getrlimit(unix.RLIMIT_NOFILE, &limit))
	none := limit
	none.Cur = 3
	require.NoError(t, unix.Setrlimit(unix.RLIMIT_NOFILE, &none))
	defer func() { require.NoError(t, unix.Setrlimit(unix.RLIMIT_NOFILE, &limit)) }()
	_, err := getSplicePipe()
	require.Error(t, err)
	exchange(t, client, server, data)
	exchange(t, server, client, data)
}
