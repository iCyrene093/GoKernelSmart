package sudoku

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Everyone waits for the attempt of Maintain, so one that got stuck must end.
func TestMultiplexDialerMaintainStuckDial(t *testing.T) {
	old := multiplexCreateTimeout
	multiplexCreateTimeout = 200 * time.Millisecond
	defer func() { multiplexCreateTimeout = old }()

	var dials atomic.Int32
	d, err := NewMultiplexDialer(func(ctx context.Context) (net.Conn, error) {
		dials.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	require.NoError(t, err)
	d.startMaintaining()
	defer d.Close()
	require.Eventually(t, func() bool { return dials.Load() >= 2 }, 3*time.Second, 10*time.Millisecond)
}
