package httpht

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

// When the path dies, so do the idle HTTP connections over it. A new conn must not wait for
// answers on one of them.
func TestIdleConnectionsOfDeadPath(t *testing.T) {
	addr := serveEcho(t, func(w http.ResponseWriter, r *http.Request, next http.Handler) {
		time.Sleep(50 * time.Millisecond) // so that requests take connections of their own
		next.ServeHTTP(w, r)
	})
	var dead atomic.Bool
	d := NewDialer("http://"+addr+"/", "key", nil, func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil || dead.Load() {
			return c, err
		}
		return &dyingConn{Conn: c, dead: &dead}, nil
	})
	defer d.Close()

	var old [4]net.Conn
	var wg sync.WaitGroup
	for i := range old {
		c, err := d.Dial()
		require.NoError(t, err)
		old[i] = c
		wg.Add(1)
		go func() {
			defer wg.Done()
			requireEcho(t, c, "hello")
		}()
	}
	wg.Wait()
	first := old[0].(*clientConn)
	require.Eventually(t, func() bool { return first.Unacknowledged() == 0 }, time.Second, time.Millisecond)

	dead.Store(true)
	_, err := first.Write([]byte("lost"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return first.Unacknowledged() > 200*time.Millisecond }, 5*time.Second, 10*time.Millisecond)
	for _, c := range old {
		require.NoError(t, c.Close())
	}

	c, err := d.Dial()
	require.NoError(t, err)
	defer c.Close()
	requireEcho(t, c, "hello again")
}

// dyingConn takes everything and passes on nothing once dead.
type dyingConn struct {
	net.Conn
	dead *atomic.Bool
}

func (c *dyingConn) Write(b []byte) (int, error) {
	if c.dead.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}
