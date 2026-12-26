package httpht

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// Over HTTP/2 every connection waits for the same dial, even after the one that
// started it is gone. A dial that got stuck must not block the later ones.
func TestStuckDialEnds(t *testing.T) {
	old := dialTimeout
	dialTimeout = 200 * time.Millisecond
	defer func() { dialTimeout = old }()

	var dials atomic.Int32
	d := NewDialer("https://example.com/", "key", &tls.Config{}, func(ctx context.Context, _, _ string) (net.Conn, error) {
		dials.Add(1)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return nil, net.ErrClosed
		}
	})
	defer d.Close()

	first, err := d.Dial()
	require.NoError(t, err)
	require.Eventually(t, func() bool { return dials.Load() == 1 }, time.Second, time.Millisecond)
	_ = first.Close()

	deadline := time.Now().Add(3 * time.Second)
	for dials.Load() < 2 {
		require.True(t, time.Now().Before(deadline), "a stuck dial blocks later connections")
		c, err := d.Dial()
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)
		_ = c.Close()
	}
}
