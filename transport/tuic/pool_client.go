package tuic

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"

	list "github.com/bahlo/generic-list-go"
)

// stallTimeout is how long nothing may arrive on a connection, while new streams are
// opened on it, before it is taken as stalled.
const stallTimeout = 5 * time.Second

// maxExhausted bounds the connections that streams nobody reads can cause.
const maxExhausted = 5

const (
	// maxOpenAttempts is how many connections a stream tries that the server takes no more on,
	// before it gets one of its own.
	maxOpenAttempts = 3
	// limitLifetime is for how long a connection gets no more streams than the server took.
	limitLifetime = time.Minute
)

type pooledClient struct {
	Client
	seen  uint64    // packets received at since
	since time.Time // of the first stream that saw no other packet

	network time.Time // fixed before the first dial, even while the handshake is pending

	watch   N.StarvedWatch
	starved bool // new streams avoid it from now on
	streams N.StreamWatch

	pending    atomic.Int64 // streams that don't count as open yet, as they wait for the connection
	limit      int64        // of streams, by the server
	limitUntil time.Time
}

func (c *pooledClient) load() int64 {
	return c.OpenStreams() + c.pending.Load()
}

func (c *pooledClient) hasRoom(maxStreams int64, now time.Time) bool {
	if c.limit > 0 && now.Before(c.limitUntil) && (c.limit < maxStreams || maxStreams <= 0) {
		maxStreams = c.limit
	}
	return maxStreams <= 0 || c.load() < maxStreams
}

// refused is called when the server took no more streams.
func (c *pooledClient) refused(now time.Time) {
	if open := c.OpenStreams(); open > 0 && (c.limit == 0 || open < c.limit || !now.Before(c.limitUntil)) {
		c.limit = open
	}
	c.limitUntil = now.Add(limitLifetime)
}

// use is called for each new stream.
func (c *pooledClient) use(now time.Time) {
	if received := c.PacketsReceived(); received == 0 || received != c.seen {
		c.seen, c.since = received, now
	}
	c.SetLastVisited(now)
}

// stalled tells whether the path of the connection looks dead: the server acknowledges
// every stream, but nothing arrived since one was opened. QUIC takes much longer to
// notice, and a new connection would work meanwhile.
func (c *pooledClient) stalled(now time.Time) bool {
	return c.outdated() || c.starved || c.silent(now)
}

func (c *pooledClient) silent(now time.Time) bool {
	received := c.PacketsReceived() // 0 without a connection, there is nothing to replace then
	return received != 0 && received == c.seen && now.Sub(c.since) >= stallTimeout
}

// dial opens a stream. Only its reads show that large packets arrive.
func (c *pooledClient) dial(ctx context.Context, metadata *C.Metadata) (net.Conn, error) {
	conn, err := c.DialContext(ctx, metadata)
	if err != nil {
		return nil, err
	}
	return &watchedStream{ExtendedConn: N.NewExtendedConn(conn), watch: &c.watch, use: c.streams.Add()}, nil
}

// watchedStream has no ReaderReplaceable and WriterReplaceable: a relay that reads and
// writes past it would not be seen.
type watchedStream struct {
	N.ExtendedConn
	watch *N.StarvedWatch
	use   *N.StreamUse
}

func (s *watchedStream) Read(b []byte) (int, error) {
	s.use.BeginRead()
	n, err := s.ExtendedConn.Read(b)
	s.use.EndRead(err == nil)
	if n > 0 {
		s.watch.Read()
	}
	return n, err
}

func (s *watchedStream) ReadBuffer(buffer *buf.Buffer) error {
	s.use.BeginRead()
	err := s.ExtendedConn.ReadBuffer(buffer)
	s.use.EndRead(err == nil)
	if err == nil {
		s.watch.Read()
	}
	return err
}

func (s *watchedStream) Write(b []byte) (int, error) {
	s.use.BeginWrite()
	defer s.use.EndWrite()
	return s.ExtendedConn.Write(b)
}

func (s *watchedStream) WriteBuffer(buffer *buf.Buffer) error {
	s.use.BeginWrite()
	defer s.use.EndWrite()
	return s.ExtendedConn.WriteBuffer(buffer)
}

func (s *watchedStream) Close() error {
	s.use.Remove()
	return s.ExtendedConn.Close()
}

func (s *watchedStream) Upstream() any { return s.ExtendedConn }

// outdated tells whether the network changed since the connection was made. It may be bound
// to an interface that isn't connected anymore.
func (c *pooledClient) outdated() bool {
	return !c.network.Equal(iface.LastChange())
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
	conn, err := openStream(t, false, func(client *pooledClient) (net.Conn, error) {
		return client.dial(ctx, metadata)
	})
	if err != nil {
		return nil, err
	}
	return N.NewRefConn(conn, t), err
}

func (t *PoolClient) ListenPacket(ctx context.Context, metadata *C.Metadata) (net.PacketConn, error) {
	pc, err := openStream(t, true, func(client *pooledClient) (net.PacketConn, error) {
		return client.ListenPacket(ctx, metadata)
	})
	if err != nil {
		return nil, err
	}
	return N.NewRefPacketConn(pc, t), nil
}

func openStream[T any](t *PoolClient, udp bool, open func(client *pooledClient) (T, error)) (stream T, err error) {
	for attempt := 1; ; attempt++ {
		var client *pooledClient
		if attempt <= maxOpenAttempts {
			client, err = t.getClient(udp)
		} else {
			client, err = t.newClient(udp)
		}
		if err != nil {
			return
		}
		stream, err = open(client)
		client.pending.Add(-1)
		if attempt > maxOpenAttempts || !errors.Is(err, TooManyOpenStreams) {
			return
		}
		_, clientsMutex := t.clients(udp)
		clientsMutex.Lock()
		client.refused(time.Now())
		clientsMutex.Unlock()
	}
}

func (t *PoolClient) clients(udp bool) (*list.List[*pooledClient], *sync.Mutex) {
	if udp {
		return &t.udpClients, &t.udpClientsMutex
	}
	return &t.tcpClients, &t.tcpClientsMutex
}

func (t *PoolClient) maxStreams() int64 {
	if t.newClientOptionV4 != nil {
		return t.newClientOptionV4.MaxOpenStreams
	}
	return t.newClientOptionV5.MaxOpenStreams
}

// newClient and getClient return a client that has the stream to be opened pending.
func (t *PoolClient) newClient(udp bool) (*pooledClient, error) {
	_, clientsMutex := t.clients(udp)
	clientsMutex.Lock()
	defer clientsMutex.Unlock()
	return t.newClientLocked(udp)
}

func (t *PoolClient) newClientLocked(udp bool) (*pooledClient, error) {
	if t.closed {
		return nil, net.ErrClosed
	}
	var client Client
	if t.newClientOptionV4 != nil {
		client = NewClientV4(t.newClientOptionV4, udp, t.dialFn)
	} else {
		client = NewClientV5(t.newClientOptionV5, udp, t.dialFn)
	}

	pooled := &pooledClient{Client: client, network: iface.LastChange(), watch: t.starvedLimit.Watch()}
	pooled.use(time.Now())
	pooled.pending.Add(1)
	clients, _ := t.clients(udp)
	clients.PushFront(pooled)
	return pooled, nil
}

func (t *PoolClient) getClient(udp bool) (*pooledClient, error) {
	clients, clientsMutex := t.clients(udp)
	clientsMutex.Lock()
	defer clientsMutex.Unlock()
	var bestClient *pooledClient
	var exhausted []*pooledClient // working, but see N.StreamWatch

	now := time.Now()
	maxStreams := t.maxStreams()
	var silence time.Time // since when the latest connection that stalled got no answer
	for it := clients.Front(); it != nil; it = it.Next() {
		if client := it.Value; client != nil && !client.outdated() && client.silent(now) && client.since.After(silence) {
			silence = client.since
		}
	}
	for it := clients.Front(); it != nil; {
		client := it.Value
		if client == nil {
			next := it.Next()
			clients.Remove(it)
			it = next
			continue
		}
		// Look for room here and not when the stream is opened: many can wait for the same
		// connection, and each one beyond its limit would make another connection for itself.
		if client.hasRoom(maxStreams, now) && (bestClient == nil || client.load() < bestClient.load()) {
			// Its streams go on if the path recovers, only new ones avoid it. The path of one
			// that wasn't used after another stalled is most likely dead as well, and it
			// would take the timeout again to find out.
			if !client.stalled(now) && (silence.IsZero() || client.since.After(silence) || client.PacketsReceived() == 0) {
				if client.streams.Exhausted(stallTimeout) {
					exhausted = append(exhausted, client)
				} else {
					bestClient = client
				}
			}
		}
		it = it.Next()
	}
	if bestClient == nil && len(exhausted) >= maxExhausted {
		fewest := 0
		for _, client := range exhausted {
			if stuck := client.streams.Stuck(stallTimeout); bestClient == nil || stuck < fewest {
				bestClient, fewest = client, stuck
			}
		}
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
	if bestClient == nil {
		return t.newClientLocked(udp)
	}
	bestClient.use(now)
	bestClient.pending.Add(1)
	return bestClient, nil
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
