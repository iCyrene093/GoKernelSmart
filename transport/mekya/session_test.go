package mekya

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	"github.com/stretchr/testify/require"
)

func countSessions(l *Listener) int {
	l.packetConn.mu.Lock()
	defer l.packetConn.mu.Unlock()
	return len(l.packetConn.sessions)
}

func newTestPair(t *testing.T) (*Listener, *Client) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := testConfig()
	l, err := Listen(context.Background(), ln, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	cfg.URL = "https://" + ln.Addr().String() + "/"
	c, err := NewClient(context.Background(), func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return l, c
}

func TestCloseDeliversAndEndsSession(t *testing.T) {
	l, c := newTestPair(t)
	conn, err := c.Dial(context.Background())
	require.NoError(t, err)
	data := make([]byte, 100_000)
	_, err = conn.Write(data)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	accepted, err := l.Accept()
	require.NoError(t, err)
	_ = accepted.SetReadDeadline(time.Now().Add(10 * time.Second))
	n, _ := io.Copy(io.Discard, accepted)
	require.EqualValues(t, len(data), n, "written before Close")
	_ = accepted.Close()
	require.Eventually(t, func() bool { return countSessions(l) == 0 }, 15*time.Second, 50*time.Millisecond)
}

// The outbound closes a replaced client together with its last connection.
func TestClientCloseDelivers(t *testing.T) {
	l, c := newTestPair(t)
	conn, err := c.Dial(context.Background())
	require.NoError(t, err)
	data := make([]byte, 100_000)
	_, err = conn.Write(data)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	_ = conn.Close()
	require.NoError(t, c.Close())
	_, err = c.Dial(context.Background())
	require.Error(t, err)

	accepted, err := l.Accept()
	require.NoError(t, err)
	_ = accepted.SetReadDeadline(time.Now().Add(10 * time.Second))
	n, _ := io.Copy(io.Discard, accepted)
	require.EqualValues(t, len(data), n, "written before Close")
	select {
	case <-c.ctx.Done():
	case <-time.After(maxLinger + time.Second):
		t.Fatal("still running")
	}
}

func TestIdleSessionIsClosed(t *testing.T) {
	l, c := newTestPair(t)
	s := l.server.Handler.(*server)
	conn, err := c.Dial(context.Background())
	require.NoError(t, err)
	_, err = conn.Write([]byte("x"))
	require.NoError(t, err)
	_, err = l.Accept()
	require.NoError(t, err)
	s.closeIdleSessions(time.Now().Add(sessionTimeout / 2))
	require.Equal(t, 1, countSessions(l), "used recently")
	_ = conn.(*clientConn).raw.Close()  // the client is gone
	require.Eventually(t, func() bool { // after the requests in flight
		s.closeIdleSessions(time.Now().Add(sessionTimeout))
		return countSessions(l) == 0
	}, 5*time.Second, 50*time.Millisecond)
	s.sessions.Range(func(_, _ any) bool {
		t.Error("session left")
		return true
	})
}

// A server whose configuration only enables mekya used to drop nearly all packets.
func TestServerDefaults(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l, err := Listen(context.Background(), ln, Config{})
	require.NoError(t, err)
	defer l.Close()
	c, err := NewClient(context.Background(), func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}, Config{URL: "https://" + ln.Addr().String() + "/"})
	require.NoError(t, err)
	defer c.Close()

	conn, err := c.Dial(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("x"))
	require.NoError(t, err)
	accepted, err := l.Accept()
	require.NoError(t, err)
	defer accepted.Close()
	data := make([]byte, 1_000_000)
	go func() { _, _ = accepted.Write(data) }()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = io.ReadFull(conn, data)
	require.NoError(t, err)
}

// A client on a slow path must still learn that the connection ended, although lots of
// other packets are queued for it. It would stay there forever if it only got those.
func TestEndOvertakesQueue(t *testing.T) {
	packetConn := newWrappedPacketConn(context.Background(), &net.TCPAddr{})
	defer packetConn.Close()
	s := newServer(context.Background(), Config{}, packetConn)
	id := []byte("session")
	session, err := s.getSession(context.Background(), id, &net.TCPAddr{})
	require.NoError(t, err)
	for i := 0; i < 1000; i++ {
		_, err = session.Write([]byte("data"))
		require.NoError(t, err)
	}
	_, err = session.Write([]byte("end"))
	require.NoError(t, err)
	packetConn.Release(session)

	var body bytes.Buffer
	require.NoError(t, writePacketBundle(&body, []byte("poll")))
	for i := 0; i < 20; i++ {
		request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body.Bytes()))
		request.Header.Set("X-Session-ID", base64.RawURLEncoding.EncodeToString(id))
		response := httptest.NewRecorder()
		s.ServeHTTP(response, request)
		require.Equal(t, http.StatusOK, response.Code)
		packet, err := readPacketBundle(response.Body)
		require.NoError(t, err)
		require.Equal(t, "end", string(packet))
		_, err = readPacketBundle(response.Body)
		require.Equal(t, io.EOF, err)
	}
}
