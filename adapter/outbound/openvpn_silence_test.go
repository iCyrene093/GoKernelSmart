package outbound

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSilenceWatch(t *testing.T) {
	var w silenceWatch
	start := time.Now()
	at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }
	since := func(s int) time.Duration { return time.Duration(s) * time.Second }

	// an idle tunnel isn't silent
	require.Zero(t, w.silence(at(600), since(600)))

	// received at 600, the first packet without an answer is sent at 610
	w.sent(at(610), since(10))
	w.sent(at(650), since(50))
	require.Equal(t, 90*time.Second, w.silence(at(700), since(100)))

	// an answer at 701 ends it, the next packet starts again
	require.Zero(t, w.silence(at(702), since(1)))
	w.sent(at(705), since(4))
	require.Equal(t, 5*time.Second, w.silence(at(710), since(9)))
}
