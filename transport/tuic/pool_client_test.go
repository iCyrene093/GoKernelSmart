package tuic

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/iface"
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
	pooledBusy, pooledIdle := &pooledClient{network: iface.LastChange(), Client: busy}, &pooledClient{network: iface.LastChange(), Client: idle}
	pool.tcpClients.PushBack(pooledBusy)
	pool.tcpClients.PushBack(pooledIdle)
	get := func() Client {
		client, err := pool.getClient(false)
		require.NoError(t, err)
		return client.Client
	}

	require.Same(t, idle, get())
	require.Same(t, idle, get()) // no answer yet, but not for long
	require.Zero(t, pooledBusy.since, "nothing was sent on it")

	pooledIdle.since = pooledIdle.since.Add(-stallTimeout)
	pooledBusy.since = time.Now() // used later, and the answer came
	busy.received++
	require.Same(t, busy, get())
	idle.received++ // the path is back
	require.Same(t, idle, get())

	pooledIdle.since = pooledIdle.since.Add(-stallTimeout)
	pooledBusy.since = pooledIdle.since.Add(-time.Second)
	busy.received++
	client := get() // the other wasn't used since then, its path is most likely dead as well
	require.NotSame(t, idle, client)
	require.NotSame(t, busy, client)
	require.Equal(t, 3, pool.tcpClients.Len())
	require.Same(t, client, get())
}

type closingClient struct {
	fakeClient
	closed bool
}

func (c *closingClient) Close() { c.closed = true }

func TestPoolClientDropsOutdated(t *testing.T) {
	pool := NewPoolClientV5(&ClientOptionV5{}, nil)
	old := &closingClient{fakeClient: fakeClient{received: 1, streams: 1}}
	client := &pooledClient{Client: old, network: iface.LastChange()}
	client.seen, client.since = 1, time.Now()
	pool.tcpClients.PushFront(client)
	get := func() Client {
		c, err := pool.getClient(false)
		require.NoError(t, err)
		return c
	}
	require.True(t, get() == Client(client))

	iface.NotifyChange()
	require.False(t, get() == Client(client), "from before the network changed")
	old.visited = time.Now().Add(-2 * time.Minute)
	get()
	require.False(t, old.closed, "its stream goes on")
	old.streams = 0
	get()
	require.True(t, old.closed)
}

type streamClient struct{ fakeClient }

func (c *streamClient) DialContext(context.Context, *C.Metadata) (net.Conn, error) {
	local, remote := net.Pipe()
	go remote.Write([]byte("x"))
	return local, nil
}

func TestPoolClientCountsReads(t *testing.T) {
	for _, read := range []bool{false, true} {
		pool := NewPoolClientV5(&ClientOptionV5{}, nil)
		client := &pooledClient{Client: &streamClient{fakeClient{received: 1}}, network: iface.LastChange(), watch: pool.starvedLimit.Watch()}
		now := time.Now()
		starved := false
		for i := 0; i < 20; i++ {
			client.Client.(*streamClient).received += 10 // acknowledgements of other streams
			now = now.Add(time.Second)
			starved = starved || client.watch.Open(now, client.BytesReceived())
			conn, err := client.dial(context.Background(), nil)
			require.NoError(t, err)
			if read {
				_, err = conn.Read(make([]byte, 1))
				require.NoError(t, err)
			}
			_ = conn.Close()
		}
		require.Equal(t, !read, starved)
	}
}

func TestPoolHandoverDuringDial(t *testing.T) {
	for _, udp := range []bool{false, true} {
		p := NewPoolClientV5(&ClientOptionV5{}, nil)
		get := func() Client {
			c, err := p.getClient(udp)
			require.NoError(t, err)
			return c.Client
		}
		first := get()
		require.Zero(t, first.PacketsReceived())
		require.Same(t, first, get(), "concurrent requests share the pending dial")
		iface.NotifyChange()
		next := get()
		require.NotSame(t, first, next, "pending handshakes belong to the old network")
		require.Same(t, next, get())
		require.NoError(t, p.Close())
	}
}

// A stream that nobody reads keeps a part of the window that all streams share.
func TestPoolClientAvoidsExhausted(t *testing.T) {
	t.Parallel()
	stuck := map[Client]int{}
	var clients []*pooledClient
	for i := 0; i < maxExhausted; i++ {
		client := &pooledClient{Client: &streamClient{fakeClient{received: 1, streams: 1}}, network: iface.LastChange()}
		for j := 0; j < 2+(i+2)%maxExhausted; j++ { // the last but one has the fewest
			client.streams.Add().EndRead(true)
			stuck[client]++
		}
		clients = append(clients, client)
	}
	time.Sleep(stallTimeout + 10*time.Millisecond)
	for _, n := range []int{maxExhausted - 1, maxExhausted} {
		pool := NewPoolClientV5(&ClientOptionV5{}, nil)
		for _, client := range clients[:n] {
			pool.tcpClients.PushBack(client)
		}
		got, err := pool.getClient(false)
		require.NoError(t, err)
		if n < maxExhausted {
			require.Zero(t, stuck[got], "a new one")
		} else {
			require.Equal(t, 2, stuck[got], "no more connections than that")
		}
	}
}

// Each of many streams that wait for a connection made one for itself once that was full.
func TestPoolClientSharesNewConnections(t *testing.T) {
	const maxStreams, count = 10, 95
	for _, udp := range []bool{false, true} {
		p := NewPoolClientV5(&ClientOptionV5{MaxOpenStreams: maxStreams}, nil)
		used := map[*pooledClient]int{}
		for i := 0; i < count; i++ {
			client, err := p.getClient(udp)
			require.NoError(t, err)
			used[client]++
		}
		require.Len(t, used, 10)
		for client, streams := range used {
			require.LessOrEqual(t, streams, maxStreams)
			client.pending.Store(0) // they failed
		}
		client, err := p.getClient(udp)
		require.NoError(t, err)
		require.Contains(t, used, client)
		require.NoError(t, p.Close())
	}
}

// limitedClient is the connection to a server that takes fewer streams than configured.
type limitedClient struct {
	fakeClient
	limit int
}

func (c *limitedClient) DialContext(context.Context, *C.Metadata) (net.Conn, error) {
	if c.streams >= c.limit {
		return nil, TooManyOpenStreams
	}
	c.streams++
	conn, _ := net.Pipe()
	return conn, nil
}

func TestPoolClientServerLimit(t *testing.T) {
	p := NewPoolClientV5(&ClientOptionV5{MaxOpenStreams: 90}, nil)
	first, second := &limitedClient{limit: 3}, &limitedClient{limit: 3}
	first.streams = 2
	pooled := &pooledClient{network: iface.LastChange(), Client: first}
	p.tcpClients.PushBack(pooled)
	p.tcpClients.PushBack(&pooledClient{network: iface.LastChange(), Client: second})
	for i := 0; i < 4; i++ {
		_, err := p.DialContext(context.Background(), &C.Metadata{})
		require.NoError(t, err)
	}
	require.Equal(t, 3, first.streams)
	require.Equal(t, 3, second.streams)
	_, err := p.getClient(false)
	require.NoError(t, err)
	require.Equal(t, 2, p.tcpClients.Len(), "the limit isn't known before a stream is refused")
	pooled.pending.Store(0)
	pooled.refused(time.Now())
	first.streams = 2
	got, err := p.getClient(false)
	require.NoError(t, err)
	require.Same(t, pooled, got)
	first.streams = 3
	got.pending.Store(0)
	require.False(t, got.hasRoom(90, time.Now()))
	require.True(t, got.hasRoom(90, time.Now().Add(limitLifetime)))
}
