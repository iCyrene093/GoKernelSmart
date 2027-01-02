package outbound

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/ssh"
	"github.com/stretchr/testify/require"
)

// silentConn is the server side of a connection whose path can die.
type silentConn struct {
	net.Conn
	dead *atomic.Bool
}

func (c silentConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.dead.Load() {
		select {}
	}
	return n, err
}

// A connection to the server that died must not be used until TCP notices.
func TestSshReplacesDeadConnection(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	var conns atomic.Int32
	dead := []*atomic.Bool{{}, {}}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			n := conns.Add(1)
			if int(n) > len(dead) {
				return
			}
			go func() {
				_, channels, requests, err := ssh.NewServerConn(silentConn{conn, dead[n-1]}, config)
				if err != nil {
					return
				}
				go ssh.DiscardRequests(requests)
				for c := range channels {
					channel, requests, err := c.Accept()
					if err != nil {
						return
					}
					go ssh.DiscardRequests(requests)
					go io.Copy(channel, channel)
				}
			}()
		}
	}()

	_, port, _ := net.SplitHostPort(l.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	s, err := NewSsh(SshOption{Name: "ssh", Server: "127.0.0.1", Port: portNumber, UserName: "user"})
	require.NoError(t, err)
	defer s.Close()
	dial := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		conn, err := s.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
		if err != nil {
			return err
		}
		t.Cleanup(func() { _ = conn.Close() })
		if _, err = conn.Write([]byte("x")); err != nil {
			return err
		}
		_, err = io.ReadFull(conn, make([]byte, 1))
		return err
	}
	require.NoError(t, dial(5*time.Second))
	require.NoError(t, dial(5*time.Second))
	require.EqualValues(t, 1, conns.Load())

	dead[0].Store(true)
	start := time.Now()
	for dial(time.Second) != nil {
		require.Less(t, time.Since(start), 3*stallTimeout)
	}
	require.EqualValues(t, 2, conns.Load())
}

// pausedConn is the server side of a connection whose path can be down for a while.
type pausedConn struct {
	net.Conn
	down *sync.RWMutex // locked while it is
}

func (c pausedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.down.RLock()
	defer c.down.RUnlock()
	return n, err
}

// The streams of a connection whose path was down must go on, also when new ones were tried
// meanwhile.
func TestSshStreamsSurviveOutage(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	var down sync.RWMutex
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				_, channels, requests, err := ssh.NewServerConn(pausedConn{conn, &down}, config)
				if err != nil {
					_ = conn.Close()
					return
				}
				go ssh.DiscardRequests(requests)
				for c := range channels {
					channel, requests, err := c.Accept()
					if err != nil {
						return
					}
					go ssh.DiscardRequests(requests)
					go io.Copy(channel, channel)
				}
			}()
		}
	}()

	_, port, _ := net.SplitHostPort(l.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	s, err := NewSsh(SshOption{Name: "ssh", Server: "127.0.0.1", Port: portNumber, UserName: "user"})
	require.NoError(t, err)
	defer s.Close()
	dial := func(timeout time.Duration) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return s.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
	}
	stream, err := dial(5 * time.Second)
	require.NoError(t, err)
	defer stream.Close()

	closed, err := dial(5 * time.Second)
	require.NoError(t, err)

	down.Lock()
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = closed.Close()
	}()
	start := time.Now()
	_, err = closed.Read(make([]byte, 1))
	require.Error(t, err)
	require.Less(t, time.Since(start), time.Second, "the end of a stream must not wait for the server")

	for start := time.Now(); time.Since(start) < 2*C.DefaultTCPTimeout+2*time.Second; {
		if _, err := dial(time.Second); err == nil {
			t.Error("a stream while the path is down")
			break
		}
	}
	down.Unlock()
	_, err = stream.Write([]byte("x"))
	require.NoError(t, err)
	require.NoError(t, stream.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = io.ReadFull(stream, make([]byte, 1))
	require.NoError(t, err)
}

// On a slow path, what the server answers to a new stream is behind the megabytes that it has
// queued for a download. New streams must not wait for that until the download is over.
func TestSshAvoidsCloggedConnection(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	var conns atomic.Int32
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			clogged := conns.Add(1) == 1
			go func() {
				_, channels, requests, err := ssh.NewServerConn(conn, config)
				if err != nil {
					_ = conn.Close()
					return
				}
				if !clogged { // the client gets no answer otherwise
					go ssh.DiscardRequests(requests)
				}
				for first := true; ; first = false {
					c, ok := <-channels
					if !ok {
						return
					}
					if clogged && !first {
						continue
					}
					channel, requests, err := c.Accept()
					if err != nil {
						return
					}
					go ssh.DiscardRequests(requests)
					go func() {
						for {
							if _, err := channel.Write([]byte("x")); err != nil {
								return
							}
							time.Sleep(100 * time.Millisecond)
						}
					}()
				}
			}()
		}
	}()

	_, port, _ := net.SplitHostPort(l.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	s, err := NewSsh(SshOption{Name: "ssh", Server: "127.0.0.1", Port: portNumber, UserName: "user"})
	require.NoError(t, err)
	defer s.Close()
	dial := func() (net.Conn, error) {
		ctx, cancel := context.WithTimeout(context.Background(), C.DefaultTCPTimeout)
		defer cancel()
		return s.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
	}
	download, err := dial()
	require.NoError(t, err)
	defer download.Close()
	go func() { // what arrives for it is progress
		_, _ = io.Copy(io.Discard, download)
	}()

	start := time.Now()
	for {
		conn, err := dial()
		if err == nil {
			_ = conn.Close()
			break
		}
		require.Less(t, time.Since(start), 2*C.DefaultTCPTimeout)
	}
	require.EqualValues(t, 2, conns.Load())
	_, err = download.Write([]byte("x"))
	require.NoError(t, err, "only new streams move")
}

// gatedConn lets the server read nothing before open is closed.
type gatedConn struct {
	net.Conn
	open chan struct{}
}

func (c gatedConn) Read(b []byte) (int, error) {
	<-c.open
	return c.Conn.Read(b)
}

// A handshake that takes longer than a stream waits must go on for the next one, or the
// server could never be used.
func TestSshSlowHandshake(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	var conns atomic.Int32
	open := make(chan struct{})
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			go func() {
				_, channels, requests, err := ssh.NewServerConn(gatedConn{conn, open}, config)
				if err != nil {
					_ = conn.Close()
					return
				}
				go ssh.DiscardRequests(requests)
				for c := range channels {
					if _, requests, err := c.Accept(); err == nil {
						go ssh.DiscardRequests(requests)
					}
				}
			}()
		}
	}()

	_, port, _ := net.SplitHostPort(l.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	s, err := NewSsh(SshOption{Name: "ssh", Server: "127.0.0.1", Port: portNumber, UserName: "user"})
	require.NoError(t, err)
	defer s.Close()
	dial := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		conn, err := s.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
		if err == nil {
			_ = conn.Close()
		}
		return err
	}
	for i := 0; i < 3; i++ {
		start := time.Now()
		require.ErrorIs(t, dial(100*time.Millisecond), context.DeadlineExceeded)
		require.Less(t, time.Since(start), time.Second)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		close(open)
	}()
	require.NoError(t, dial(5*time.Second))
	require.NoError(t, dial(5*time.Second))
	require.EqualValues(t, 1, conns.Load())
}

// Close must end a handshake, and whoever waits for it.
func TestSshCloseWhileConnecting(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	portNumber, _ := strconv.Atoi(port)
	s, err := NewSsh(SshOption{Name: "ssh", Server: "127.0.0.1", Port: portNumber, UserName: "user"})
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() {
		_, err := s.DialContext(context.Background(), &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 80})
		result <- err
	}()
	conn, err := l.Accept()
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, s.Close())
	select {
	case err := <-result:
		require.ErrorIs(t, err, net.ErrClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting")
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = io.Copy(io.Discard, conn) // the version, then the end
	require.False(t, errors.Is(err, os.ErrDeadlineExceeded))
}
