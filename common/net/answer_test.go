package net

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAnswerWait(t *testing.T) {
	defer func(d time.Duration) { answerTimeout = d }(answerTimeout)
	answerTimeout = 50 * time.Millisecond

	tests := []struct {
		name   string
		dead   bool
		oneWay bool
		then   func(w *AnswerWait, received *atomic.Uint64)
		ended  bool
	}{
		{name: "dead path", dead: true, ended: true},
		{name: "slow destination"},
		{name: "answered", dead: true, then: func(w *AnswerWait, _ *atomic.Uint64) { w.Done() }},
		{name: "dead in one direction", oneWay: true, then: func(_ *AnswerWait, received *atomic.Uint64) { received.Add(1) }, ended: true},
		{name: "something else arrived", dead: true, then: func(_ *AnswerWait, received *atomic.Uint64) { received.Add(1) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var w AnswerWait
			var received atomic.Uint64
			received.Store(5)
			ended := make(chan struct{})
			require.True(t, w.Begin())
			require.False(t, w.Begin())
			w.Watch(received.Load, func(_ time.Duration, arrived bool) bool { return test.dead && !arrived || test.oneWay }, func() { close(ended) })
			if test.then != nil {
				test.then(&w, &received)
			}
			select {
			case <-ended:
				require.True(t, test.ended)
			case <-time.After(200 * time.Millisecond):
				require.False(t, test.ended)
			}
			w.Done()
		})
	}
}

func TestUnacknowledged(t *testing.T) {
	require.Zero(t, Unacknowledged(nil))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	conn, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	_, err = conn.Write([]byte("data that nobody reads"))
	require.NoError(t, err)
	require.Zero(t, Unacknowledged(conn))
	require.NoError(t, conn.Close())
	require.Zero(t, Unacknowledged(conn))
}
