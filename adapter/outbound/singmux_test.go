package outbound

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	mux "github.com/metacubex/sing-mux"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/network"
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

func TestYamuxConnCloseEndsReadOnDeadPath(t *testing.T) {
	local, remote := net.Pipe() // takes nothing
	t.Cleanup(func() {
		_ = local.Close()
		_ = remote.Close()
	})
	config := yamux.DefaultConfig()
	config.LogOutput = io.Discard
	session, err := yamux.Client(local, config, nil)
	require.NoError(t, err)
	stream, err := session.OpenStream(context.Background())
	require.NoError(t, err)
	upload, err := session.OpenStream(context.Background())
	require.NoError(t, err)
	go func() { // fills the queue of the session
		for {
			if _, err := upload.Write([]byte{0}); err != nil {
				return
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)

	client := newYamuxConn(stream)
	done := make(chan error, 1)
	go func() {
		_, err := client.Read(make([]byte, 1))
		done <- err
	}()
	go client.Close()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(3 * time.Second):
		require.Fail(t, "the read still waits")
	}
}

type muxServer struct{}

func (muxServer) NewConnection(_ context.Context, conn net.Conn, _ M.Metadata) error {
	_, err := io.Copy(conn, conn)
	return err
}

func (muxServer) NewPacketConnection(context.Context, network.PacketConn, M.Metadata) error {
	return net.ErrClosed
}

func (muxServer) NewError(context.Context, error) {}

// muxProxy connects to a mux server.
type muxProxy struct {
	ProxyAdapter
	service *mux.Service
	conns   atomic.Int32
}

func (p *muxProxy) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	p.conns.Add(1)
	client, server := net.Pipe()
	go func() {
		_ = p.service.NewConnection(context.Background(), server, M.Metadata{Destination: mux.Destination})
		_ = server.Close()
	}()
	return NewConn(client, p), nil
}

func TestMuxManyStreams(t *testing.T) {
	service, err := mux.NewService(mux.ServiceOptions{
		NewStreamContext: func(ctx context.Context, _ net.Conn) context.Context { return ctx },
		Logger:           logger.NOP(),
		Handler:          muxServer{},
	})
	require.NoError(t, err)
	for _, test := range []struct {
		protocol string
		option   SingMuxOption
		streams  int
		conns    int32
	}{
		{"yamux", SingMuxOption{MaxConnections: 1}, 1200, 2},
		{"yamux", SingMuxOption{MaxConnections: 2}, 1200, 2},
		{"yamux", SingMuxOption{MaxStreams: 5000}, 1200, 2},
		{"yamux", SingMuxOption{MaxStreams: 600}, 1200, 2},
		{"h2mux", SingMuxOption{MaxConnections: 1}, 600, 3},
		{"h2mux", SingMuxOption{MaxConnections: 3}, 600, 3},
		{"smux", SingMuxOption{MaxConnections: 1}, 1200, 1},
	} {
		test.option.Protocol = test.protocol
		direct := NewDirect()
		proxy := &muxProxy{ProxyAdapter: direct, service: service}
		outbound, err := NewSingMux(test.option, proxy)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		for i := 0; i < test.streams; i++ {
			conn, err := outbound.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "a.test", DstPort: 80})
			require.NoError(t, err)
			_, err = conn.Write([]byte("hello"))
			require.NoError(t, err)
			got := make([]byte, 5)
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err, "stream %d", i)
			defer conn.Close()
		}
		require.Equal(t, test.conns, proxy.conns.Load(), test.protocol)
		cancel()
		require.NoError(t, outbound.Close())
	}
}
