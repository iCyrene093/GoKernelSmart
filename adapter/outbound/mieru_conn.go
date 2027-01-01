package outbound

import (
	"context"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// mieruAnswerTimeout is how long a session that was given up is kept for its answer. The
// client ends a connection on which nothing arrives for about as long.
const mieruAnswerTimeout = time.Minute

// dialMieruSession is for a client over TCP. Such a client takes the answer to a session
// that is already gone as an error of the connection, and ends all other sessions on it.
// On a slow path answers arrive after the dial timed out, so a session is only closed
// after its answer. The client waits for it without looking at ctx.
func dialMieruSession(ctx context.Context, dial func(ctx context.Context) (net.Conn, error)) (net.Conn, error) {
	type result struct {
		conn net.Conn
		err  error
	}
	dialed := make(chan result, 1)
	go func() {
		conn, err := dial(ctx)
		if err != nil && conn != nil { // the handshake failed
			go closeMieruSession(conn)
			conn = nil
		}
		dialed <- result{conn, err}
	}()
	select {
	case r := <-dialed:
		return r.conn, r.err
	case <-ctx.Done():
		go func() {
			if r := <-dialed; r.conn != nil {
				_ = r.conn.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

// closeMieruSession closes a session whose answer may not have arrived yet.
func closeMieruSession(session net.Conn) {
	_ = session.SetReadDeadline(time.Now().Add(mieruAnswerTimeout))
	_, _ = session.Read(make([]byte, 1))
	_ = session.Close()
}

// mieruEarlyConn is a session without a handshake in its dial. The first write sends the
// request and waits for the answer, for 10 seconds or until Close.
type mieruEarlyConn struct {
	net.Conn
	first    sync.Mutex // held by the first write
	answered atomic.Bool
	failed   atomic.Bool
	once     sync.Once
	closed   chan struct{}
}

func newMieruEarlyConn(conn net.Conn) *mieruEarlyConn {
	return &mieruEarlyConn{Conn: conn, closed: make(chan struct{})}
}

func (c *mieruEarlyConn) Write(b []byte) (int, error) {
	if c.answered.Load() {
		return c.Conn.Write(b)
	}
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	data := append([]byte(nil), b...) // may be in use after Close
	go func() {
		n, err := c.write(data)
		done <- result{n, err}
	}()
	select {
	case r := <-done:
		return r.n, r.err
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *mieruEarlyConn) write(b []byte) (int, error) {
	c.first.Lock()
	defer c.first.Unlock()
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	n, err := c.Conn.Write(b)
	if err != nil {
		c.failed.Store(true)
	} else {
		c.answered.Store(true)
	}
	return n, err
}

// NeedHandshake is true until the first write got its answer.
func (c *mieruEarlyConn) NeedHandshake() bool {
	return !c.answered.Load() && !c.failed.Load()
}

// Close doesn't wait for the first write, which the Close of the client does.
func (c *mieruEarlyConn) Close() (err error) {
	c.once.Do(func() {
		close(c.closed)
		if c.answered.Load() {
			err = c.Conn.Close()
			return
		}
		go func() {
			c.first.Lock()
			defer c.first.Unlock()
			if c.failed.Load() {
				closeMieruSession(mieruSessionOf(c.Conn))
			} else {
				_ = c.Conn.Close()
			}
		}()
	})
	return err
}

// mieruSessionOf returns the session in a connection of the client that refuses to read
// after its first write failed. Its type isn't exported.
func mieruSessionOf(conn net.Conn) net.Conn {
	if v := reflect.Indirect(reflect.ValueOf(conn)); v.Kind() == reflect.Struct {
		if field := v.FieldByName("Conn"); field.IsValid() && field.CanInterface() {
			if session, ok := field.Interface().(net.Conn); ok {
				return session
			}
		}
	}
	return conn
}
