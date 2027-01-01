package outbound

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net"
	"strconv"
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
