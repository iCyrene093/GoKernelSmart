package snell

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPoolDropsStale(t *testing.T) {
	pool := NewPool(func(context.Context) (*Snell, error) {
		return &Snell{Conn: &recordingConn{readData: []byte{CommandTunnel, 'x'}}}, nil
	})
	defer pool.Close()
	get := func() *PoolConn {
		conn, err := pool.Get()
		require.NoError(t, err)
		return conn.(*PoolConn)
	}
	idle := func() *recordingConn {
		conn := &recordingConn{readData: []byte{CommandTunnel, 'x'}}
		pool.put(&Snell{Conn: conn})
		return conn
	}
	past := func() { pool.waiting = pool.waiting.Add(-staleTimeout) }

	get()
	require.True(t, pool.waiting.IsZero(), "a new connection says nothing about the idle ones")

	first, second := idle(), idle()
	conn := get()
	require.Same(t, first, conn.Conn)
	past()
	_, err := conn.Read(make([]byte, 1))
	require.NoError(t, err)
	require.Same(t, second, get().Conn, "the first one got an answer")

	third := idle()
	require.Same(t, third, get().Conn, "not for long enough")
	fourth := idle()
	past()
	require.NotSame(t, fourth, get().Conn)
	require.True(t, fourth.closed)
	require.True(t, time.Since(pool.waiting) > time.Hour, "the wait is over")
}
