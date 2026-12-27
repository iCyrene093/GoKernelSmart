package outbound

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"

	"github.com/metacubex/quic-go"
)

const (
	// stallTimeout is how long nothing may arrive on the connections of a client,
	// while new streams are opened on them, before it is taken as stalled.
	stallTimeout = 5 * time.Second
	// maxRetiredClients bounds the connections that slow destinations, which look
	// the same as a dead path over TCP, can cause.
	maxRetiredClients = 4
)

// sharedClient hands out a client that carries many streams on few connections.
//
// When the path of such a connection dies silently (the network changed, a NAT
// forgot it, the server restarted), it takes the transport half a minute or more
// to notice, and all new streams fail until then although a new connection would
// work. So once a client stalled, new streams go to a new one. The old one is only
// retired: its streams go on if the path recovers, and it is closed after the last.
type sharedClient[T any] struct {
	make  func(watch *pathWatch) (T, error)
	close func(T) error

	starved N.StarvedLimit

	mu      sync.Mutex
	current *clientLease[T]
	retired map[*clientLease[T]]struct{}
	closed  bool
}

type clientLease[T any] struct {
	client T
	watch  pathWatch
	refs   int // guarded by sharedClient.mu
}

// newSharedClient makes the first client at once, to report a wrong config. make
// must have the connections of the client counted by watch.
func newSharedClient[T any](make func(watch *pathWatch) (T, error), close func(T) error) (*sharedClient[T], error) {
	s := &sharedClient[T]{make: make, close: close, retired: map[*clientLease[T]]struct{}{}}
	lease, err := s.newLease()
	if err != nil {
		return nil, err
	}
	s.current = lease
	return s, nil
}

func (s *sharedClient[T]) newLease() (*clientLease[T], error) {
	lease := &clientLease[T]{}
	lease.watch.starved = s.starved.Watch()
	client, err := s.make(&lease.watch)
	if err != nil {
		return nil, err
	}
	lease.client = client
	return lease, nil
}

func (s *sharedClient[T]) acquire(packets bool) (*clientLease[T], error) {
	var unused *clientLease[T]
	defer func() {
		if unused != nil {
			_ = s.close(unused.client)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, net.ErrClosed
	}
	now := time.Now()
	stalled := s.current.watch.stalled(now)
	if !packets && s.current.watch.starving(now) { // one of a few packets is fine with little
		stalled = true
	}
	if stalled && len(s.retired) < maxRetiredClients {
		lease, err := s.newLease()
		if err != nil {
			return nil, err
		}
		if s.current.refs > 0 {
			s.retired[s.current] = struct{}{}
		} else {
			unused = s.current
		}
		s.current = lease
	}
	s.current.refs++
	return s.current, nil
}

func (s *sharedClient[T]) release(lease *clientLease[T]) {
	s.mu.Lock()
	lease.refs--
	_, retired := s.retired[lease]
	last := retired && lease.refs == 0
	if last {
		delete(s.retired, lease)
	}
	s.mu.Unlock()
	if last {
		_ = s.close(lease.client)
	}
}

func (s *sharedClient[T]) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	retired := s.retired
	s.retired = nil
	s.mu.Unlock()
	for lease := range retired {
		_ = s.close(lease.client)
	}
	return s.close(s.current.client)
}

// Dial opens a stream with dial. The client is in use until the stream is closed.
func (s *sharedClient[T]) Dial(dial func(client T) (net.Conn, error)) (net.Conn, error) {
	return s.dial(false, dial)
}

// DialForPackets is Dial for a stream that carries packets.
func (s *sharedClient[T]) DialForPackets(dial func(client T) (net.Conn, error)) (net.Conn, error) {
	return s.dial(true, dial)
}

func (s *sharedClient[T]) dial(packets bool, dial func(client T) (net.Conn, error)) (net.Conn, error) {
	lease, err := s.acquire(packets)
	if err != nil {
		return nil, err
	}
	conn, err := dial(lease.client)
	if err != nil {
		s.release(lease)
		return nil, err
	}
	return &leasedConn{ExtendedConn: N.NewExtendedConn(conn), release: func() { s.release(lease) }}, nil
}

// ListenPacket is Dial for packets.
func (s *sharedClient[T]) ListenPacket(listen func(client T) (net.PacketConn, error)) (net.PacketConn, error) {
	lease, err := s.acquire(true)
	if err != nil {
		return nil, err
	}
	conn, err := listen(lease.client)
	if err != nil {
		s.release(lease)
		return nil, err
	}
	return &leasedPacketConn{EnhancePacketConn: N.NewEnhancePacketConn(conn), release: func() { s.release(lease) }}, nil
}

type leasedConn struct {
	N.ExtendedConn
	once    sync.Once
	release func()
}

func (c *leasedConn) Close() error {
	defer c.once.Do(c.release)
	return c.ExtendedConn.Close()
}

func (c *leasedConn) Upstream() any           { return c.ExtendedConn }
func (c *leasedConn) ReaderReplaceable() bool { return true }
func (c *leasedConn) WriterReplaceable() bool { return true }

type leasedPacketConn struct {
	N.EnhancePacketConn
	once    sync.Once
	release func()
}

func (c *leasedPacketConn) Close() error {
	defer c.once.Do(c.release)
	return c.EnhancePacketConn.Close()
}

func (c *leasedPacketConn) Upstream() any           { return c.EnhancePacketConn }
func (c *leasedPacketConn) ReaderReplaceable() bool { return true }
func (c *leasedPacketConn) WriterReplaceable() bool { return true }

// pathWatch tells whether anything still arrives on the connections of a client.
type pathWatch struct {
	progress atomic.Uint64 // connections made and reads that returned data

	mu           sync.Mutex
	seen         uint64        // the progress at since
	since        time.Time     // of the first stream that saw no progress
	received     func() uint64 // packets, by the latest QUIC connection
	lastReceived uint64
	bytes        func() uint64 // received by the same connection
	starved      N.StarvedWatch
	conns        map[*connActivity]struct{} // see watchMuxConn
}

// connActivity is for a client that has several connections at a time and picks one of
// them for a stream: those that work would hide the ones whose path died.
type connActivity struct {
	reads, writes atomic.Uint64

	// guarded by pathWatch.mu
	seenReads, seenWrites uint64
	since                 time.Time // of the first stream after which nothing was read
}

func (a *connActivity) stalled(now time.Time) bool {
	reads, writes := a.reads.Load(), a.writes.Load()
	if a.since.IsZero() || reads != a.seenReads || writes == a.seenWrites { // or nothing was asked
		a.seenReads, a.seenWrites, a.since = reads, writes, now
		return false
	}
	return now.Sub(a.since) >= stallTimeout
}

// stalled is called for each new stream. As streams are only opened to send
// something, two of them without any progress in between mean that the first one got
// no reaction. Without a connection there is nothing to replace.
func (w *pathWatch) stalled(now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	connStalled := false
	for conn := range w.conns {
		if conn.stalled(now) {
			connStalled = true
		}
	}
	if connStalled {
		return true
	}
	if w.received != nil {
		if received := w.received(); received != w.lastReceived {
			w.lastReceived = received
			w.progress.Add(1)
		}
	}
	progress := w.progress.Load()
	if progress == 0 {
		return false
	}
	if progress != w.seen {
		w.seen, w.since = progress, now
		return false
	}
	return now.Sub(w.since) >= stallTimeout
}

func (w *pathWatch) watchQUIC(conn *quic.Conn) {
	w.watchPackets(func() uint64 { return conn.ConnectionStats().PacketsReceived })
	w.watchBytes(func() uint64 { return conn.ConnectionStats().BytesReceived })
}

func (w *pathWatch) watchPackets(received func() uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.received, w.lastReceived = received, 0
	w.progress.Add(1)
}

func (w *pathWatch) watchBytes(received func() uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.bytes = received
}

// starving is called for each new stream that is not for packets.
func (w *pathWatch) starving(now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bytes != nil && w.starved.Open(now, w.bytes())
}

func (w *pathWatch) watchConn(conn net.Conn) net.Conn {
	w.progress.Add(1)
	return &watchedConn{Conn: conn, watch: w}
}

// watchMuxConn also takes the client as stalled when only this connection is. It is for
// protocols where the peer reacts to every stream on the connection of that stream.
func (w *pathWatch) watchMuxConn(conn net.Conn) net.Conn {
	w.progress.Add(1)
	c := &watchedConn{Conn: conn, watch: w, activity: &connActivity{}}
	w.addActivity(c.activity)
	return c
}

func (w *pathWatch) watchMuxPacketConn(conn net.PacketConn) net.PacketConn {
	w.progress.Add(1)
	c := &watchedPacketConn{PacketConn: conn, watch: w, activity: &connActivity{}}
	w.addActivity(c.activity)
	return c
}

func (w *pathWatch) addActivity(a *connActivity) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conns == nil {
		w.conns = map[*connActivity]struct{}{}
	}
	w.conns[a] = struct{}{}
}

func (w *pathWatch) removeActivity(a *connActivity) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.conns, a)
}

func (w *pathWatch) watchPacketConn(conn net.PacketConn) net.PacketConn {
	w.progress.Add(1)
	return &watchedPacketConn{PacketConn: conn, watch: w}
}

// watchedConn has no ReaderReplaceable: reads past it would not be counted.
type watchedConn struct {
	net.Conn
	watch    *pathWatch
	activity *connActivity // nil unless from watchMuxConn
}

func (c *watchedConn) Upstream() any { return c.Conn }

func (c *watchedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.watch.progress.Add(1)
		if c.activity != nil {
			c.activity.reads.Add(1)
		}
	}
	return n, err
}

func (c *watchedConn) Write(b []byte) (int, error) {
	if c.activity != nil {
		c.activity.writes.Add(1)
	}
	return c.Conn.Write(b)
}

func (c *watchedConn) Close() error {
	if c.activity != nil {
		c.watch.removeActivity(c.activity)
	}
	return c.Conn.Close()
}

type watchedPacketConn struct {
	net.PacketConn
	watch    *pathWatch
	activity *connActivity // nil unless from watchMuxPacketConn
}

func (c *watchedPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(b)
	if err == nil {
		c.watch.progress.Add(1)
		if c.activity != nil {
			c.activity.reads.Add(1)
		}
	}
	return n, addr, err
}

func (c *watchedPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.activity != nil {
		c.activity.writes.Add(1)
	}
	return c.PacketConn.WriteTo(b, addr)
}

func (c *watchedPacketConn) Close() error {
	if c.activity != nil {
		c.watch.removeActivity(c.activity)
	}
	return c.PacketConn.Close()
}

func (c *watchedPacketConn) SetReadBuffer(bytes int) error {
	if conn, ok := c.PacketConn.(interface{ SetReadBuffer(int) error }); ok {
		return conn.SetReadBuffer(bytes)
	}
	return nil
}

func (c *watchedPacketConn) SetWriteBuffer(bytes int) error {
	if conn, ok := c.PacketConn.(interface{ SetWriteBuffer(int) error }); ok {
		return conn.SetWriteBuffer(bytes)
	}
	return nil
}
