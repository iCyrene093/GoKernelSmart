package outbound

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type slowCloseConn struct {
	net.Conn
	resume chan struct{}
	closed atomic.Bool
}

func (c *slowCloseConn) Close() error {
	<-c.resume
	c.closed.Store(true)
	return nil
}

func (s *sharedClient[T]) testRefs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current.refs
}

func TestSharedClientDialEndsInTime(t *testing.T) {
	s, _ := newTestSharedClient(t)
	defer s.Close()
	resume := make(chan struct{})
	conn := &slowCloseConn{resume: make(chan struct{})}
	close(conn.resume)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := s.Dial(ctx, func(*testClient) (net.Conn, error) {
		<-resume
		return conn, nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, 1, s.testRefs(), "the client is still in use")

	close(resume)
	require.Eventually(t, func() bool { return s.testRefs() == 0 }, time.Second, time.Millisecond)
	require.True(t, conn.closed.Load(), "nobody else closes it")
}

// The client may have a better error than the context.
func TestSharedClientKeepsDialError(t *testing.T) {
	s, _ := newTestSharedClient(t)
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := s.Dial(ctx, func(*testClient) (net.Conn, error) {
		<-ctx.Done()
		time.Sleep(10 * time.Millisecond)
		return nil, net.ErrClosed
	})
	require.ErrorIs(t, err, net.ErrClosed)
	require.Zero(t, s.testRefs())
}

func TestSharedClientCloseEndsInTime(t *testing.T) {
	s, _ := newTestSharedClient(t)
	defer s.Close()
	conn := &slowCloseConn{resume: make(chan struct{})}
	stream, err := s.Dial(context.Background(), func(*testClient) (net.Conn, error) { return conn, nil })
	require.NoError(t, err)
	start := time.Now()
	require.NoError(t, stream.Close())
	require.Less(t, time.Since(start), time.Second)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, s.testRefs(), "the client is still in use")
	close(conn.resume)
	require.Eventually(t, func() bool { return s.testRefs() == 0 }, time.Second, time.Millisecond)
}
