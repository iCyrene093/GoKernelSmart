package net

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStreamWatch(t *testing.T) {
	var w StreamWatch
	require.False(t, w.Exhausted(0))

	old := func(since *atomic.Int64) { since.Add(-int64(time.Minute)) }
	a, b, c := w.Add(), w.Add(), w.Add()
	a.BeginRead() // waits for data
	b.BeginRead()
	b.EndRead(true)
	require.Zero(t, w.Stuck(time.Minute), "not for long")
	old(&b.unread)
	require.Equal(t, 1, w.Stuck(time.Minute))
	require.False(t, w.Exhausted(time.Minute), "one stream gets only its own window")

	c.EndRead(true)
	old(&c.unread)
	require.True(t, w.Exhausted(time.Minute))
	c.BeginRead()
	require.False(t, w.Exhausted(time.Minute), "reads again")
	c.EndRead(false)
	require.Equal(t, 1, w.Stuck(time.Minute), "there is nothing more to read")

	b.BeginWrite()
	old(&b.blocked)
	require.True(t, w.Exhausted(time.Minute))
	require.Equal(t, 1, w.Stuck(time.Minute), "counted once")
	b.EndWrite()
	require.False(t, w.Exhausted(time.Minute))

	b.Remove()
	b.Remove()
	require.Zero(t, w.Stuck(time.Minute))
}
