package outbound

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	CN "github.com/metacubex/mihomo/common/net"

	"github.com/stretchr/testify/require"
)

// mieruTestSession tells when it is closed.
type mieruTestSession struct {
	net.Conn
	closed chan struct{}
}

func (s *mieruTestSession) Close() error {
	close(s.closed)
	return s.Conn.Close()
}

func newMieruTestSession() (session *mieruTestSession, server net.Conn) {
	client, server := net.Pipe()
	return &mieruTestSession{Conn: client, closed: make(chan struct{})}, server
}

func (s *mieruTestSession) requireOpen(t *testing.T) {
	t.Helper()
	select {
	case <-s.closed:
		t.Fatal("closed before its answer")
	case <-time.After(50 * time.Millisecond):
	}
}

func (s *mieruTestSession) requireClosed(t *testing.T) {
	t.Helper()
	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("still open")
	}
}

func TestMieruSessionKeptForItsAnswer(t *testing.T) {
	t.Run("dial failed", func(t *testing.T) {
		session, server := newMieruTestSession()
		conn, err := dialMieruSession(context.Background(), func(context.Context) (net.Conn, error) {
			return session, io.ErrNoProgress
		})
		require.Nil(t, conn)
		require.ErrorIs(t, err, io.ErrNoProgress)
		session.requireOpen(t)
		_, _ = server.Write([]byte("x"))
		session.requireClosed(t)
	})
	t.Run("canceled", func(t *testing.T) {
		session, server := newMieruTestSession()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		conn, err := dialMieruSession(ctx, func(context.Context) (net.Conn, error) {
			_, err := io.ReadFull(session, make([]byte, 1))
			return session, err
		})
		require.Nil(t, conn)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		session.requireOpen(t)
		_, _ = server.Write([]byte("x"))
		session.requireClosed(t)
	})
	t.Run("no session", func(t *testing.T) {
		conn, err := dialMieruSession(context.Background(), func(context.Context) (net.Conn, error) {
			return nil, io.ErrNoProgress
		})
		require.Nil(t, conn)
		require.ErrorIs(t, err, io.ErrNoProgress)
	})
	t.Run("dialed", func(t *testing.T) {
		session, _ := newMieruTestSession()
		conn, err := dialMieruSession(context.Background(), func(context.Context) (net.Conn, error) {
			return session, nil
		})
		require.NoError(t, err)
		require.Equal(t, session, conn)
		session.requireOpen(t)
	})
}

// Like the EarlyConn of the client: Close waits for the first write, which waits for the
// answer, and when that failed nothing can be read.
type mieruTestEarly struct {
	net.Conn
	result  chan error
	written chan struct{}
}

func (c *mieruTestEarly) Write(b []byte) (int, error) {
	select {
	case <-c.written:
		return 0, net.ErrClosed
	default:
	}
	defer close(c.written)
	if err := <-c.result; err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *mieruTestEarly) Read([]byte) (int, error) { return 0, errors.New("handshake failed") }

func (c *mieruTestEarly) Close() error {
	<-c.written
	return c.Conn.Close()
}

func TestMieruEarlySessionKeptForItsAnswer(t *testing.T) {
	for _, failed := range []bool{false, true} {
		session, server := newMieruTestSession()
		early := &mieruTestEarly{Conn: session, result: make(chan error, 1), written: make(chan struct{})}
		conn := &mieruEarlyConn{Conn: early}
		require.True(t, CN.NeedHandshake(&leasedConn{ExtendedConn: CN.NewExtendedConn(conn)}))
		write := make(chan error, 1)
		go func() {
			_, err := conn.Write([]byte("x"))
			write <- err
		}()
		time.Sleep(10 * time.Millisecond)
		start := time.Now()
		require.NoError(t, conn.Close())
		require.Less(t, time.Since(start), time.Second, "must not wait")
		session.requireOpen(t)
		if failed {
			early.result <- io.ErrNoProgress
			require.ErrorIs(t, <-write, io.ErrNoProgress)
			session.requireOpen(t)
			_, _ = server.Write([]byte("x"))
		} else {
			early.result <- nil
			require.NoError(t, <-write)
		}
		session.requireClosed(t)
		require.False(t, conn.NeedHandshake())
		_, err := conn.Write([]byte("x"))
		require.Error(t, err)
	}
}
