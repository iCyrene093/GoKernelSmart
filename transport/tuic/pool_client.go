package tuic

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"

	list "github.com/bahlo/generic-list-go"
)

// stallTimeout is how long nothing may arrive on a connection, while new streams are
// opened on it, before it is taken as stalled.
const stallTimeout = 5 * time.Second

type pooledClient struct {
	Client
	seen  uint64    // packets received at since
	since time.Time // of the first stream that saw no other packet

	network time.Time // the last change of the network before the connection was made

	watch   N.StarvedWatch
	starved bool // new streams avoid it from now on
}

// use is called for each new stream.
func (c *pooledClient) use(now time.Time) {
	if received := c.PacketsReceived(); received == 0 || received != c.seen {
		c.seen, c.since = received, now
	}
	if c.seen == 0 {
		c.network = iface.LastChange()
	}
	c.SetLastVisited(now)
}

// stalled tells whether the path of the connection looks dead: the server acknowledges
// every stream, but nothing arrived since one was opened. QUIC takes much longer to
// notice, and a new connection would work meanwhile.
func (c *pooledClient) stalled(now time.Time) bool {
	received := c.PacketsReceived() // 0 without a connection, there is nothing to replace then
	return c.outdated() || c.starved || received != 0 && received == c.seen && now.Sub(c.since) >= stallTimeout
}

// outdated tells whether the network changed since the connection was made. It may be bound
// to an interface that isn't connected anymore.
func (c *pooledClient) outdated() bool {
	return c.PacketsReceived() != 0 && !c.network.Equal(iface.LastChange())
}

type PoolClient struct {
	newClientOptionV4 *ClientOptionV4
	newClientOptionV5 *ClientOptionV5

	dialFn          DialFunc
	tcpClients      list.List[*pooledClient]
	tcpClientsMutex sync.Mutex
	udpClients      list.List[*pooledClient]
	udpClientsMutex sync.Mutex
	starvedLimit    N.StarvedLimit
	closed          bool // guarded by both mutexes
}

// Close closes the connections. The clients can't rely on their finalizer for that:
// they reach themselves through dialFn and the outbound it belongs to.
func (t *PoolClient) Close() error {
	t.tcpClientsMutex.Lock()
	defer t.tcpClientsMutex.Unlock()
	t.udpClientsMutex.Lock()
	defer t.udpClientsMutex.Unlock()
	t.closed = true
	for _, clients := range []*list.List[*pooledClient]{&t.tcpClients, &t.udpClients} {
		for it := clients.Front(); it != nil; it = it.Next() {
			it.Value.Close()
		}
		clients.Init()
	}
	return nil
}

func (t *PoolClient) DialContext(ctx context.Context, metadata *C.Metadata) (net.Conn, error) {
	client, err := t.getClient(false)
	if err != nil {
		return nil, err
	}
	conn, err := client.DialContext(ctx, metadata)
	if errors.Is(err, TooManyOpenStreams) {
		client, err = t.newClient(false)
		if err != nil {
			return nil, err
		}
		conn, err = client.DialContext(ctx, metadata)
	}
	if err != nil {
		return nil, err
	}
	return N.NewRefConn(conn, t), err
}

func (t *PoolClient) ListenPacket(ctx context.Context, metadata *C.Metadata) (net.PacketConn, error) {
	client, err := t.getClient(true)
	if err != nil {
		return nil, err
	}
	pc, err := client.ListenPacket(ctx, metadata)
	if errors.Is(err, TooManyOpenStreams) {
		client, err = t.newClient(true)
		if err != nil {
			return nil, err
		}
		pc, err = client.ListenPacket(ctx, metadata)
	}
	if err != nil {
		return nil, err
	}
	return N.NewRefPacketConn(pc, t), nil
}

func (t *PoolClient) newClient(udp bool) (client Client, err error) {
	clients := &t.tcpClients
	clientsMutex := &t.tcpClientsMutex
	if udp {
		clients = &t.udpClients
		clientsMutex = &t.udpClientsMutex
	}

	clientsMutex.Lock()
	defer clientsMutex.Unlock()

	if t.closed {
		return nil, net.ErrClosed
	}
	if t.newClientOptionV4 != nil {
		client = NewClientV4(t.newClientOptionV4, udp, t.dialFn)
	} else {
		client = NewClientV5(t.newClientOptionV5, udp, t.dialFn)
	}

	pooled := &pooledClient{Client: client, watch: t.starvedLimit.Watch()}
	pooled.use(time.Now())
	clients.PushFront(pooled)
	return client, nil
}

func (t *PoolClient) getClient(udp bool) (Client, error) {
	clients := &t.tcpClients
	clientsMutex := &t.tcpClientsMutex
	if udp {
		clients = &t.udpClients
		clientsMutex = &t.udpClientsMutex
	}
	var bestClient *pooledClient

	func() {
		clientsMutex.Lock()
		defer clientsMutex.Unlock()
		now := time.Now()
		for it := clients.Front(); it != nil; {
			client := it.Value
			if client == nil {
				next := it.Next()
				clients.Remove(it)
				it = next
				continue
			}
			if bestClient == nil || client.OpenStreams() < bestClient.OpenStreams() {
				// its streams go on if the path recovers, only new ones avoid it
				if !client.stalled(now) {
					bestClient = client
				}
			}
			it = it.Next()
		}
		for it := clients.Front(); it != nil; {
			client := it.Value
			idle := 30 * time.Minute
			if client.starved || client.outdated() { // never used again
				idle = time.Minute
			}
			if client != bestClient && client.OpenStreams() == 0 && now.Sub(client.LastVisited()) > idle {
				client.Close()
				next := it.Next()
				clients.Remove(it)
				it = next
				continue
			}
			it = it.Next()
		}
		if bestClient != nil && !udp && bestClient.watch.Open(now, bestClient.BytesReceived()) {
			bestClient.starved = true
			bestClient = nil
		}
		if bestClient != nil {
			bestClient.use(now)
		}
	}()

	if bestClient == nil {
		return t.newClient(udp)
	} else {
		return bestClient, nil
	}
}

func NewPoolClientV4(clientOption *ClientOptionV4, dialFn DialFunc) *PoolClient {
	p := &PoolClient{
		dialFn: dialFn,
	}
	newClientOption := *clientOption
	p.newClientOptionV4 = &newClientOption
	return p
}

func NewPoolClientV5(clientOption *ClientOptionV5, dialFn DialFunc) *PoolClient {
	p := &PoolClient{
		dialFn: dialFn,
	}
	newClientOption := *clientOption
	p.newClientOptionV5 = &newClientOption
	return p
}
