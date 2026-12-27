package trusttunnel

import (
	"context"
	"testing"
	"time"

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

// The path of the connections that were idle all the time is dead too.
func TestPoolClientReplacesIdleWithStalled(t *testing.T) {
	pool, err := NewPoolClient(context.Background(), ClientOptions{TLSConfig: &vmess.TLSConfig{}})
	require.NoError(t, err)
	defer pool.Close()
	now := time.Now()
	add := func(since time.Duration) *Client {
		client, err := NewClient(context.Background(), pool.options)
		require.NoError(t, err)
		client.reads.Store(1)
		client.use(now.Add(since))
		return client
	}
	idle, dead, waiting, fresh := add(-time.Minute), add(-stallTimeout), add(-2*time.Second), add(-time.Second)
	idle.reads.Add(1)
	fresh.reads.Add(1)
	pool.clients = []*Client{idle, dead, waiting, fresh}

	client, err := pool.getClient()
	require.NoError(t, err)
	require.Same(t, fresh, client)
	require.Equal(t, []*Client{fresh}, pool.clients)
	require.Error(t, idle.ctx.Err())
	require.Error(t, waiting.ctx.Err())
}
