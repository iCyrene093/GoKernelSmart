package gun

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/httputils"

	"github.com/stretchr/testify/require"
)

// Without it, a stream to a server that never answers would stay open for good.
func TestConnCloseEndsRequest(t *testing.T) {
	t.Parallel()
	for _, answered := range []bool{false, true} {
		answered := answered
		ctx, cancel := context.WithCancel(context.Background())
		_, writer := io.Pipe()
		conn := &Conn{
			initFn: func(*httputils.NetAddr) (io.ReadCloser, error) {
				if answered {
					return io.NopCloser(nil), nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			},
			writer: writer,
			cancel: cancel,
		}
		done := make(chan error, 1)
		go func() { done <- conn.Init() }()
		if answered {
			require.NoError(t, <-done)
		}
		start := time.Now()
		_ = conn.Close()
		require.Less(t, time.Since(start), time.Second)
		select {
		case <-ctx.Done():
			if !answered {
				require.Greater(t, time.Since(start), closeTimeout/2, "what was written still has some time")
				require.Error(t, <-done)
			}
		case <-time.After(2 * closeTimeout):
			require.Fail(t, "still open")
		}
	}
}

// A dial ends by closing the conn, while its request may still wait for a connection.
func TestConnCloseEndsWrite(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	_, writer := io.Pipe()
	conn := &Conn{
		initFn: func(*httputils.NetAddr) (io.ReadCloser, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
		writer: writer,
		cancel: cancel,
	}
	go conn.Init()
	<-started
	time.AfterFunc(50*time.Millisecond, func() { _ = conn.Close() })
	start := time.Now()
	_, err := conn.Write([]byte("x"))
	require.ErrorIs(t, err, net.ErrClosed)
	require.Less(t, time.Since(start), closeTimeout/2)
}
