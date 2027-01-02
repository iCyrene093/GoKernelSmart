package mekya

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// delayed copies from src to dst, and everything arrives later.
func delayed(dst, src net.Conn, delay time.Duration) {
	defer dst.Close()
	type chunk struct {
		data []byte
		at   time.Time
	}
	chunks := make(chan chunk, 1<<16)
	go func() {
		defer close(chunks)
		for {
			buf := make([]byte, 16<<10)
			n, err := src.Read(buf)
			if err != nil {
				return
			}
			chunks <- chunk{buf[:n], time.Now().Add(delay)}
		}
	}()
	for c := range chunks {
		time.Sleep(time.Until(c.at))
		if _, err := dst.Write(c.data); err != nil {
			return
		}
	}
}

// With a few round trips for each connection and a request for every packet, more and more
// requests used to wait for a connection, and nothing got through.
func TestLatency(t *testing.T) {
	const delay = 100 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l, err := Listen(context.Background(), ln, Config{})
	require.NoError(t, err)
	defer l.Close()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(conn, conn) }()
		}
	}()

	var dials atomic.Int32
	c, err := NewClient(context.Background(), func(ctx context.Context) (net.Conn, error) {
		dials.Add(1)
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			return nil, err
		}
		time.Sleep(6 * delay) // TCP and TLS
		near, far := net.Pipe()
		go delayed(far, conn, delay)
		go delayed(conn, far, delay)
		return near, nil
	}, Config{URL: "https://" + ln.Addr().String() + "/", H2PoolSize: 8})
	require.NoError(t, err)
	defer c.Close()

	const sessions = 4
	errs := make(chan error, sessions)
	for i := 0; i < sessions; i++ {
		conn, err := c.Dial(context.Background())
		require.NoError(t, err)
		defer conn.Close()
		raw := conn.(*clientConn).raw
		go func() {
			data := make([]byte, 20_000)
			for end := time.Now().Add(4 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
				if _, err := conn.Write(data); err != nil {
					return
				}
			}
		}()
		go func() {
			data := make([]byte, 20_000)
			for end := time.Now().Add(4 * time.Second); time.Now().Before(end); {
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				if _, err := io.ReadFull(conn, data); err != nil {
					errs <- err
					return
				}
				if n := raw.inFlight.Load(); n > 3*maxInFlight {
					errs <- fmt.Errorf("%d requests at once", n)
					return
				}
			}
			errs <- nil
		}()
	}
	for i := 0; i < sessions; i++ {
		require.NoError(t, <-errs)
	}
	require.LessOrEqual(t, dials.Load(), int32(32))
}

// While the server can't be reached, retransmissions and polls must not add requests without
// end, as all of them would be sent once it is back.
func TestOutage(t *testing.T) {
	c, err := NewClient(context.Background(), func(ctx context.Context) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, Config{URL: "https://a.test/"})
	require.NoError(t, err)
	defer c.Close()
	conn, err := c.Dial(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write(make([]byte, 100_000))
	require.NoError(t, err)
	raw := conn.(*clientConn).raw
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		require.LessOrEqual(t, raw.inFlight.Load(), int64(maxWaiting))
	}
	require.NotZero(t, raw.inFlight.Load())
}
