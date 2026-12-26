package trusttunnel

import (
	"context"
	"testing"

	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/stretchr/testify/require"
)

func TestPoolClientReplacesStalled(t *testing.T) {
	pool, err := NewPoolClient(context.Background(), ClientOptions{TLSConfig: &vmess.TLSConfig{}, MaxConnections: 1})
	require.NoError(t, err)
	get := func() *Client {
		client, err := pool.getClient()
		require.NoError(t, err)
		return client
	}

	first := get()
	first.since = first.since.Add(-stallTimeout)
	require.Same(t, first, get(), "it has no connection yet")

	first.reads.Store(1)
	require.Same(t, first, get())
	first.count.Store(2) // two streams on it
	first.since = first.since.Add(-stallTimeout)
	second := get()
	require.NotSame(t, first, second)
	require.NoError(t, first.ctx.Err(), "its streams may go on")
	require.Same(t, second, get())
	require.Len(t, pool.clients, 1)

	second.reads.Store(1)
	require.Same(t, second, get())
	second.since = second.since.Add(-stallTimeout)
	require.NotSame(t, second, get())
	require.Error(t, second.ctx.Err(), "nothing used it")
	require.Len(t, pool.retired, 2)

	require.NoError(t, pool.Close())
	require.Error(t, first.ctx.Err())
	_, err = pool.getClient()
	require.Error(t, err)
}
