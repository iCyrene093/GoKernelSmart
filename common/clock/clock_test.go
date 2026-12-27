package clock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClockNeverGoesBack(t *testing.T) {
	c := &clock{}
	hour := int64(time.Hour)
	require.Zero(t, c.observe(0))
	require.Zero(t, c.observe(-tolerance), "jitter")
	require.Zero(t, c.observe(tolerance))
	require.Zero(t, c.observe(3*hour), "set forward, or the system slept")
	require.Equal(t, 8*hour, c.observe(-5*hour), "set back")
	require.Equal(t, 8*hour, c.observe(-5*hour))
	require.Equal(t, 8*hour, c.observe(-4*hour))
	require.Equal(t, 9*hour, c.observe(-5*hour))
}

func TestNow(t *testing.T) {
	require.WithinDuration(t, time.Now(), Now(), time.Second)
	require.Zero(t, Offset())
}
