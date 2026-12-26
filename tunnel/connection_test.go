package tunnel

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUnansweredPackets(t *testing.T) {
	// send returns after how long the session is renewed, 0 for not at all
	send := func(interval, limit time.Duration, received func(at time.Duration) int64) time.Duration {
		var u unansweredPackets
		start := time.Now()
		for at := time.Duration(0); at <= limit; at += interval {
			if u.sent(start.Add(at), received(at)) {
				return at
			}
		}
		return 0
	}
	silentAfter := func(end time.Duration) func(at time.Duration) int64 {
		return func(at time.Duration) int64 {
			if at > end {
				at = end
			}
			return 1 + int64(at)
		}
	}
	never := func(time.Duration) int64 { return 0 }

	require.Zero(t, send(time.Second, time.Hour, silentAfter(time.Hour)), "answered")
	require.Equal(t, 40*time.Second, send(time.Second, time.Hour, silentAfter(10*time.Second)), "path died")
	require.Equal(t, 40*time.Second, send(5*time.Second, time.Hour, silentAfter(10*time.Second)), "handshake retries")
	require.Zero(t, send(15*time.Second, time.Hour, silentAfter(0)), "keepalives")
	require.Zero(t, send(25*time.Second, time.Hour, never), "keepalives only")
	require.Equal(t, unansweredTimeoutOneWay, send(time.Second, time.Hour, never), "one way")
}
