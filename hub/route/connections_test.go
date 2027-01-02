package route

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/require"
)

type closeTestTracker struct {
	statistic.Tracker
	blocks chan struct{}
	closed chan struct{}
}

func (c *closeTestTracker) Abort() error {
	if c.blocks != nil {
		<-c.blocks
	}
	close(c.closed)
	return nil
}

func TestCloseTrackersDoesNotWaitForADeadOne(t *testing.T) {
	dead := &closeTestTracker{blocks: make(chan struct{}), closed: make(chan struct{})}
	other := &closeTestTracker{closed: make(chan struct{})}
	start := time.Now()
	closeTrackers(dead, other)
	require.Less(t, time.Since(start), 5*closeTimeout)
	select {
	case <-other.closed:
	default:
		t.Fatal("the other one is still open")
	}
	close(dead.blocks)
	<-dead.closed

	start = time.Now()
	closeTrackers()
	require.Less(t, time.Since(start), closeTimeout)
}
