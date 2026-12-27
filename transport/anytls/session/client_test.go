package session

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/transport/anytls/padding"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/network"
	"github.com/stretchr/testify/require"
)

// silencedConn drops everything once its path is dead.
type silencedConn struct {
	net.Conn
	silent *atomic.Bool
}

func (c *silencedConn) Write(b []byte) (int, error) {
	if c.silent.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

func newTestClient(t *testing.T) (*Client, func() (dials int), func()) {
	scheme := &atomic.Pointer[padding.PaddingFactory]{}
	padding.UpdatePaddingScheme(padding.DefaultPaddingScheme, scheme)
	var mu sync.Mutex
	dials, path := 0, new(atomic.Bool)
	client := NewClient(context.Background(), func(context.Context) (net.Conn, error) {
		mu.Lock()
		defer mu.Unlock()
		dials++
		left, right := net.Pipe()
		go NewServerSession(right, func(stream *Stream) {
			defer stream.Close()
			_ = stream.HandshakeSuccess()
			_, _ = io.ReadFull(stream, make([]byte, 1))
			_, _ = stream.Write([]byte("y"))
			_, _ = io.Copy(io.Discard, stream)
		}, scheme).Run()
		return &silencedConn{Conn: left, silent: path}, nil
	}, scheme, "test", 0, 0, 0, false)
	t.Cleanup(func() { _ = client.Close() })
	return client, func() int {
			mu.Lock()
			defer mu.Unlock()
			return dials
		}, func() {
			mu.Lock()
			defer mu.Unlock()
			path.Store(true)
			path = new(atomic.Bool)
		}
}

func ask(t *testing.T, client *Client, timeout time.Duration) (net.Conn, error) {
	stream, err := client.CreateStream(context.Background())
	require.NoError(t, err)
	_, err = stream.Write([]byte("x"))
	require.NoError(t, err)
	_ = stream.SetReadDeadline(time.Now().Add(timeout))
	_, err = io.ReadFull(stream, make([]byte, 1))
	return stream, err
}

func TestClientReusesSession(t *testing.T) {
	client, dials, _ := newTestClient(t)
	for i := 0; i < 3; i++ {
		stream, err := ask(t, client, time.Second)
		require.NoError(t, err)
		// the relay would close the whole session with it
		_, ok := common.Cast[network.WriteCloser](stream)
		require.False(t, ok)
		require.NoError(t, stream.Close())
	}
	require.Equal(t, 1, dials())
}

func TestClientDropsDeadSessions(t *testing.T) {
	client, dials, kill := newTestClient(t)
	var streams []net.Conn
	for i := 0; i < 5; i++ {
		stream, err := ask(t, client, time.Second)
		require.NoError(t, err)
		streams = append(streams, stream)
	}
	for _, stream := range streams {
		require.NoError(t, stream.Close())
	}
	require.Equal(t, 5, dials())
	require.Equal(t, 5, client.idleSession.Len())
	kill()

	stream, err := ask(t, client, 50*time.Millisecond)
	require.Error(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, 4, client.idleSession.Len(), "it got no answer")

	stream, err = ask(t, client, 2*synAckTimeout)
	require.Error(t, err)
	_ = stream.Close()
	require.Eventually(t, func() bool {
		client.idleSessionLock.Lock()
		defer client.idleSessionLock.Unlock()
		return client.idleSession.IsEmpty()
	}, time.Second, 10*time.Millisecond)

	stream, err = ask(t, client, time.Second)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, 6, dials())
}
