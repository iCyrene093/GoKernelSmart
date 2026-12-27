package tuic

import (
	"context"
	"net"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type fakeClient struct {
	Client
	received, streams int
	visited           time.Time
}

func (c *fakeClient) PacketsReceived() uint64    { return uint64(c.received) }
func (c *fakeClient) BytesReceived() uint64      { return uint64(c.received) * 1500 }
func (c *fakeClient) OpenStreams() int64         { return int64(c.streams) }
func (c *fakeClient) LastVisited() time.Time     { return c.visited }
func (c *fakeClient) SetLastVisited(t time.Time) { c.visited = t }
func (c *fakeClient) Close()                     {}
func (c *fakeClient) DialContext(context.Context, *C.Metadata) (net.Conn, error) {
	return nil, net.ErrClosed
}

func TestPoolClientAvoidsStalled(t *testing.T) {
	pool := NewPoolClientV5(&ClientOptionV5{}, nil)
	busy, idle := &fakeClient{received: 10, streams: 5}, &fakeClient{received: 10}
	pooledBusy, pooledIdle := &pooledClient{Client: busy}, &pooledClient{Client: idle}
	pool.tcpClients.PushBack(pooledBusy)
	pool.tcpClients.PushBack(pooledIdle)
	get := func() Client {
		client, err := pool.getClient(false)
		require.NoError(t, err)
		if pooled, ok := client.(*pooledClient); ok {
			return pooled.Client
		}
		return client
	}

	require.Same(t, idle, get())
	require.Same(t, idle, get()) // no answer yet, but not for long
	require.Zero(t, pooledBusy.since, "nothing was sent on it")

	pooledIdle.since = pooledIdle.since.Add(-stallTimeout)
	require.Same(t, busy, get())
	idle.received++ // the path is back
	require.Same(t, idle, get())

	pooledIdle.since = pooledIdle.since.Add(-stallTimeout)
	pooledBusy.since = pooledBusy.since.Add(-stallTimeout)
	client := get() // both are dead
	require.NotSame(t, idle, client)
	require.NotSame(t, busy, client)
	require.Equal(t, 3, pool.tcpClients.Len())
}
