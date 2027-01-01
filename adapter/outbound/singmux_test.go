package outbound

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/yamux"
	"github.com/stretchr/testify/require"
)

func yamuxPair(t *testing.T) (client net.Conn, server *yamux.Stream) {
	local, remote := net.Pipe()
	config := yamux.DefaultConfig()
	config.LogOutput = io.Discard
	clientSession, err := yamux.Client(local, config, nil)
	require.NoError(t, err)
	serverSession, err := yamux.Server(remote, config, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = clientSession.Close()
		_ = serverSession.Close()
	})
	stream, err := clientSession.OpenStream(context.Background())
	require.NoError(t, err)
	client = newYamuxConn(stream)
	require.IsType(t, (*yamuxConn)(nil), client)
	_, err = client.Write([]byte("hello"))
	require.NoError(t, err)
	server, err = serverSession.AcceptStream()
	require.NoError(t, err)
	return client, server
}

// The server must notice at once that a client doesn't want the rest of a download.
func TestYamuxConnCloseEndsDownload(t *testing.T) {
	client, server := yamuxPair(t)
	done := make(chan error, 1)
	go func() {
		_, err := server.Write(make([]byte, 64<<20)) // more than the window takes
		done <- err
	}()
	_, err := io.ReadFull(client, make([]byte, 1000))
	require.NoError(t, err)
	require.NoError(t, client.Close())
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the server still waits")
	}
	upload, err := io.ReadAll(server)
	require.NoError(t, err)
	require.Equal(t, "hello", string(upload))
}

func TestYamuxConnHalfClose(t *testing.T) {
	client, server := yamuxPair(t)
	require.NoError(t, client.(interface{ CloseWrite() error }).CloseWrite())
	upload, err := io.ReadAll(server)
	require.NoError(t, err)
	require.Equal(t, "hello", string(upload))
	_, err = server.Write([]byte("world"))
	require.NoError(t, err)
	require.NoError(t, server.CloseWrite())
	download, err := io.ReadAll(client)
	require.NoError(t, err)
	require.Equal(t, "world", string(download))
	require.NoError(t, client.Close())
}
