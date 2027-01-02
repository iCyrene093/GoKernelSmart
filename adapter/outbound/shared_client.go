package outbound

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/sing/common/buf"
)

const (
	// stallTimeout is how long nothing may arrive on the connections of a client,
	// while new streams are opened on them, before it is taken as stalled.
	stallTimeout = 5 * time.Second
	// maxRetiredClients bounds the connections that slow destinations, which look
	// the same as a dead path over TCP, can cause.
	maxRetiredClients = 4
	// stuckTimeout is how long all streams of a retired client must have been stuck before
	// it makes room for another one.
	stuckTimeout = time.Minute
	// minMaxStreams keeps a peer that is slow to forget closed streams from making every
	// client look full with only a few.
	minMaxStreams = 50
	// maxDialAttempts is how many clients a dial tries that find theirs full.
	maxDialAttempts = 4
	// refusedPause is how far apart streams that wait at the same time get refused.
	refusedPause = 100 * time.Millisecond
	// overrunTimeout is how long a dial whose context is done, or the end of a stream, may
	// take before it goes on in the background.
	overrunTimeout = 200 * time.Millisecond
)

// sharedClient hands out a client that carries many streams on few connections.
//
// When the path of such a connection dies silently (the network changed, a NAT
// forgot it, the server restarted), it takes the transport half a minute or more
// to notice, and all new streams fail until then although a new connection would
// work. So once a client stalled, new streams go to a new one. The old one is only
// retired: its streams go on if the path recovers, and it is closed after the last.
//
// The same goes for a client with streams that nobody reads, see N.StreamWatch.
//
// A peer also limits how many streams a connection has at a time, and more would wait until
// others end. Further streams then get another client beside the full one.
type sharedClient[T any] struct {
	make  func(watch *pathWatch) (T, error)
	close func(T) error

	starved N.StarvedLimit

	// how long streams must have been stuck to avoid a client, and to give up a retired one
	avoidAfter, giveUpAfter time.Duration

	mu         sync.Mutex
	current    *clientLease[T]
	retired    map[*clientLease[T]]struct{}
	full       map[*clientLease[T]]struct{} // in use again once enough streams ended
	maxStreams int                          // of a client, 0 until the peer refused one
	closed     bool
}

type clientLease[T any] struct {
	client  T
	watch   pathWatch
	streams N.StreamWatch

	// guarded by sharedClient.mu
	refs    int
	network time.Time // the last change of the network before the client was in use
	limit   int       // of refs, when it was full
	suspect bool      // the path may be dead, so only its streams go on
}

// newSharedClient makes the first client at once, to report a wrong config. make
// must have the connections of the client counted by watch.
func newSharedClient[T any](make func(watch *pathWatch) (T, error), close func(T) error) (*sharedClient[T], error) {
	s := &sharedClient[T]{
		make:        make,
		close:       close,
		avoidAfter:  stallTimeout,
		giveUpAfter: stuckTimeout,
		retired:     map[*clientLease[T]]struct{}{},
		full:        map[*clientLease[T]]struct{}{},
	}
	lease, err := s.newLease()
	if err != nil {
		return nil, err
	}
	s.current = lease
	return s, nil
}

func (s *sharedClient[T]) newLease() (*clientLease[T], error) {
	lease := &clientLease[T]{network: iface.LastChange()}
	lease.watch.starved = s.starved.Watch()
	client, err := s.make(&lease.watch)
	if err != nil {
		return nil, err
	}
	lease.client = client
	return lease, nil
}

func (s *sharedClient[T]) acquire(packets bool) (*clientLease[T], error) {
	var unused []*clientLease[T]
	defer func() {
		for _, lease := range unused {
			_ = s.close(lease.client)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, net.ErrClosed
	}
	if s.maxStreams > 0 && s.current.refs >= s.maxStreams {
		if err := s.replaceFull(s.maxStreams); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	stalled := s.current.watch.stalled(now)
	if !packets && s.current.watch.starving(now) { // one of a few packets is fine with little
		stalled = true
	}
	exhausted := s.current.streams.Exhausted(s.avoidAfter)
	// Its connections may be bound to an interface that isn't connected anymore.
	changed := false
	if change := iface.LastChange(); !change.Equal(s.current.network) {
		if s.current.refs == 0 && s.current.watch.current() == 0 {
			s.current.network = change
		} else {
			changed = true
		}
	}
	// Limit speculative replacements only. A network change requires a
	// fresh client even when every slot is busy. Old streams still drain.
	room := s.current.refs == 0 || len(s.retired) < maxRetiredClients
	if exhausted && !stalled && !room { // while the path works, its streams would not recover with it
		for lease := range s.retired {
			if lease.streams.Stuck(s.giveUpAfter) == lease.refs {
				delete(s.retired, lease)
				unused = append(unused, lease)
				room = true
				break
			}
		}
	}
	if changed || (stalled || exhausted) && room {
		lease, err := s.newLease()
		if err != nil {
			return nil, err
		}
		if s.current.refs > 0 {
			s.retired[s.current] = struct{}{}
		} else {
			unused = append(unused, s.current)
		}
		s.current = lease
		if changed || stalled {
			for lease := range s.full {
				lease.suspect = true
			}
		}
	}
	s.current.refs++
	return s.current, nil
}

// replaceFull puts a client with room in use instead of the current one, that the peer allows
// limit streams. It must be called with s.mu held.
func (s *sharedClient[T]) replaceFull(limit int) error {
	var next *clientLease[T]
	for lease := range s.full {
		// The one with the most streams, so that the others can end.
		if !lease.suspect && lease.refs*4 <= lease.limit*3 && (next == nil || lease.refs > next.refs) {
			next = lease
		}
	}
	if next == nil {
		lease, err := s.newLease()
		if err != nil {
			return err
		}
		next = lease
	}
	delete(s.full, next)
	s.current.limit = limit
	s.full[s.current] = struct{}{}
	s.current = next
	return nil
}

// limited is release for a stream that the peer refused since there were too many on the
// client. It tells whether another client may do better.
func (s *sharedClient[T]) limited(lease *clientLease[T]) bool {
	s.mu.Lock()
	// Many can be refused at the same time. One that was must not count for the next, or the
	// limit looks higher than it is, and later streams wait for their refusal again.
	last := s.releaseLocked(lease)
	limit := lease.refs
	again := !s.closed && limit > 0
	if again {
		if limit >= minMaxStreams && (s.maxStreams == 0 || limit < s.maxStreams) {
			s.maxStreams = limit
		}
		if s.current == lease {
			again = s.replaceFull(limit) == nil
		} else if limit < lease.limit {
			lease.limit = limit
		}
	}
	s.mu.Unlock()
	if last {
		_ = s.close(lease.client)
	}
	return again
}

func (s *sharedClient[T]) release(lease *clientLease[T]) {
	s.mu.Lock()
	last := s.releaseLocked(lease)
	s.mu.Unlock()
	if last {
		_ = s.close(lease.client)
	}
}

// releaseLocked tells whether the client must be closed.
func (s *sharedClient[T]) releaseLocked(lease *clientLease[T]) bool {
	lease.refs--
	_, retired := s.retired[lease]
	_, full := s.full[lease]
	last := (retired || full) && lease.refs == 0
	if last {
		delete(s.retired, lease)
		delete(s.full, lease)
	}
	return last
}

func (s *sharedClient[T]) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	retired, full := s.retired, s.full
	s.retired, s.full = nil, nil
	s.mu.Unlock()
	for _, leases := range []map[*clientLease[T]]struct{}{retired, full} {
		for lease := range leases {
			_ = s.close(lease.client)
		}
	}
	return s.close(s.current.client)
}

// Dial opens a stream with dial. The client is in use until the stream is closed.
func (s *sharedClient[T]) Dial(ctx context.Context, dial func(client T) (net.Conn, error)) (net.Conn, error) {
	return s.dial(ctx, false, dial)
}

// DialForPackets is Dial for a stream that carries packets.
func (s *sharedClient[T]) DialForPackets(ctx context.Context, dial func(client T) (net.Conn, error)) (net.Conn, error) {
	return s.dial(ctx, true, dial)
}

func (s *sharedClient[T]) dial(ctx context.Context, packets bool, dial func(client T) (net.Conn, error)) (net.Conn, error) {
	conn, lease, err := openInTime(ctx, s, packets, dial)
	if err != nil {
		return nil, err
	}
	return &leasedConn{
		ExtendedConn: N.NewExtendedConn(conn),
		silence:      silence{watch: &lease.watch},
		use:          lease.streams.Add(),
		release:      func() { s.release(lease) },
		packets:      packets,
	}, nil
}

// ListenPacket is Dial for packets.
func (s *sharedClient[T]) ListenPacket(ctx context.Context, listen func(client T) (net.PacketConn, error)) (net.PacketConn, error) {
	conn, lease, err := openInTime(ctx, s, true, listen)
	if err != nil {
		return nil, err
	}
	return &leasedPacketConn{EnhancePacketConn: N.NewEnhancePacketConn(conn), silence: silence{watch: &lease.watch}, release: func() { s.release(lease) }}, nil
}

// openInTime is openLeased, but returns when ctx is done. Many clients don't: a dial may wait for
// the lock that another one holds while it connects, or for a connection that takes no
// more data as its path is dead. A group could not tell by then that the node failed, and
// the application would wait much longer than for any other node.
func openInTime[T any, S io.Closer](ctx context.Context, s *sharedClient[T], packets bool, open func(client T) (S, error)) (stream S, lease *clientLease[T], err error) {
	type result struct {
		stream S
		lease  *clientLease[T]
		err    error
	}
	done := make(chan result, 1)
	go func() {
		stream, lease, err := openLeased(ctx, s, packets, open)
		done <- result{stream, lease, err}
	}()
	select {
	case r := <-done:
		return r.stream, r.lease, r.err
	case <-ctx.Done():
	}
	timer := time.NewTimer(overrunTimeout) // its own error tells more
	defer timer.Stop()
	select {
	case r := <-done:
		return r.stream, r.lease, r.err
	case <-timer.C:
	}
	go func() {
		if r := <-done; r.err == nil {
			_ = r.stream.Close()
			s.release(r.lease)
		}
	}()
	return stream, nil, ctx.Err()
}

// openLeased calls open with a client, and again with another one when the peer allows no
// more streams on the first.
func openLeased[T any, S io.Closer](ctx context.Context, s *sharedClient[T], packets bool, open func(client T) (S, error)) (stream S, lease *clientLease[T], err error) {
	for attempt := 1; ; attempt++ {
		lease, err = s.acquire(packets)
		if err != nil {
			return stream, nil, err
		}
		if stream, err = open(lease.client); err == nil {
			return stream, lease, nil
		}
		if attempt == maxDialAttempts || ctx.Err() != nil || !isStreamLimit(err) {
			s.release(lease)
			return stream, nil, err
		}
		if !s.limited(lease) {
			return stream, nil, err
		}
		if errors.Is(err, N.ErrStreamLimit) {
			// It waited for a stream, and maybe others with it. The limit is only known
			// when they were refused as well, and a part of them would wait again before.
			time.Sleep(refusedPause)
		}
	}
}

// closeInTime ends a stream. That sends something, and it may take long on a connection whose
// path is dead. What waits for it, like a test of the node, must not take as long.
func closeInTime(stream io.Closer, release func()) error {
	done := make(chan error, 1)
	go func() {
		err := stream.Close()
		release()
		done <- err
	}()
	timer := time.NewTimer(overrunTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return nil
	}
}

func isStreamLimit(err error) bool {
	var limitReached *quic.StreamLimitReachedError
	return errors.Is(err, N.ErrStreamLimit) || errors.As(err, &limitReached)
}

// silence finds out that nothing arrived on the client since a stream sent something. It
// tells the watch when the stream is closed: the only UDP session of an application gets
// opened again after a while without an answer, and this one stream would otherwise be
// the first that the watch sees without progress.
type silence struct {
	watch *pathWatch

	mu      sync.Mutex
	sampled time.Time
	seen    uint64    // the progress at since
	since   time.Time // of the first write that saw no progress
}

func (s *silence) sent() {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.sampled) < time.Second { // not for each packet
		return
	}
	s.sampled = now
	if progress := s.watch.current(); s.since.IsZero() || progress != s.seen {
		s.seen, s.since = progress, now
	}
}

func (s *silence) closed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.since.IsZero() {
		s.watch.unanswered(s.seen, s.since)
	}
}

type leasedConn struct {
	N.ExtendedConn
	silence silence
	use     *N.StreamUse
	once    sync.Once
	release func()
	packets bool
	answer  N.AnswerWait
}

func (c *leasedConn) Read(b []byte) (int, error) {
	c.use.BeginRead()
	n, err := c.ExtendedConn.Read(b)
	c.use.EndRead(err == nil)
	if n > 0 && !c.packets {
		c.answer.Done()
		c.silence.watch.starved.Read()
	}
	return n, err
}

func (c *leasedConn) ReadBuffer(buffer *buf.Buffer) error {
	c.use.BeginRead()
	err := c.ExtendedConn.ReadBuffer(buffer)
	c.use.EndRead(err == nil)
	if err == nil && !c.packets {
		c.answer.Done()
		c.silence.watch.starved.Read()
	}
	return err
}

func (c *leasedConn) Write(b []byte) (int, error) {
	c.sent()
	c.use.BeginWrite()
	defer c.use.EndWrite()
	return c.ExtendedConn.Write(b)
}

func (c *leasedConn) WriteBuffer(buffer *buf.Buffer) error {
	c.sent()
	c.use.BeginWrite()
	defer c.use.EndWrite()
	return c.ExtendedConn.WriteBuffer(buffer)
}

// sent is called before each write.
func (c *leasedConn) sent() {
	if c.packets { // a destination can take its time to answer over TCP
		c.silence.sent()
		return
	}
	if c.answer.Begin() {
		c.answer.Watch(c.silence.watch.current, c.silence.watch.dead, func() { _ = c.Close() })
	}
}

func (c *leasedConn) Close() (err error) {
	c.once.Do(func() {
		c.answer.Done()
		c.silence.closed()
		c.use.Remove()
		err = closeInTime(c.ExtendedConn, c.release)
	})
	return err
}

// LocalAddr tells from which address of this host the stream leaves, also for streams that
// don't know. Without it, a stream would not be closed when the host loses that address.
func (c *leasedConn) LocalAddr() net.Addr {
	if c.silence.watch.moves {
		return &net.TCPAddr{}
	}
	addr := c.ExtendedConn.LocalAddr()
	if !hasIP(addr) {
		if local := c.silence.watch.localAddr(); local != nil {
			return local
		}
	}
	return addr
}

// Detached is for N.Detached.
func (c *leasedConn) Detached() (detached, known bool) { return c.silence.watch.detached() }

// Upstream has no ReaderReplaceable and WriterReplaceable with it: a relay that reads and
// writes past the conn would not be seen.
func (c *leasedConn) Upstream() any { return c.ExtendedConn }

type leasedPacketConn struct {
	N.EnhancePacketConn
	silence silence
	once    sync.Once
	release func()
}

func (c *leasedPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	c.silence.sent()
	return c.EnhancePacketConn.WriteTo(b, addr)
}

func (c *leasedPacketConn) Close() (err error) {
	c.once.Do(func() {
		c.silence.closed()
		err = closeInTime(c.EnhancePacketConn, c.release)
	})
	return err
}

func (c *leasedPacketConn) Upstream() any           { return c.EnhancePacketConn }
func (c *leasedPacketConn) ReaderReplaceable() bool { return true }
func (c *leasedPacketConn) WriterReplaceable() bool { return true }

// pathWatch tells whether anything still arrives on the connections of a client.
type pathWatch struct {
	progress atomic.Uint64 // connections made and reads that returned data
	clogged  atomic.Bool   // what arrives is late, so that new streams would open too slowly
	moves    bool          // streams go on over new connections by themselves

	mu           sync.Mutex
	seen         uint64        // the progress at since
	since        time.Time     // of the first stream that saw no progress
	received     func() uint64 // changes when something arrives on the latest QUIC connection
	lastReceived uint64
	bytes        func() uint64 // received by the same connection
	acks         bool          // the peer answers each packet, whatever becomes of its data
	starved      N.StarvedWatch
	conns        map[*connActivity]struct{} // see watchMuxConn
	latest       net.Conn                   // from watchConn
	sockets      map[*watchedConn]struct{}  // open TCP connections, to ask the system about
}

// connActivity is for a client that has several connections at a time and picks one of
// them for a stream: those that work would hide the ones whose path died.
type connActivity struct {
	reads, writes atomic.Uint64
	local         net.Addr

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
	if w.clogged.Load() {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	connStalled := false
	for conn := range w.conns {
		if conn.stalled(now) {
			connStalled = true
		}
	}
	// Keepalives of the peer may still arrive when only the other direction is dead.
	if connStalled || w.deadSockets(stallTimeout) > 0 {
		return true
	}
	progress := w.currentLocked()
	if progress == 0 {
		return false
	}
	if progress != w.seen {
		w.seen, w.since = progress, now
		return false
	}
	return now.Sub(w.since) >= stallTimeout
}

func (w *pathWatch) current() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.currentLocked()
}

func (w *pathWatch) currentLocked() uint64 {
	if w.received != nil {
		if received := w.received(); received != w.lastReceived {
			w.lastReceived = received
			w.progress.Add(1)
		}
	}
	return w.progress.Load()
}

// dead tells whether nothing got to the peer for d because the path is dead, when something
// was sent, and whether there was progress since. Without packets that the peer has to answer,
// only the system knows. If there was progress, one of the connections may still work.
func (w *pathWatch) dead(d time.Duration, progress bool) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.acks {
		return !progress
	}
	dead := w.deadSockets(d)
	return dead > 0 && (!progress || dead == len(w.sockets))
}

// detached is N.Detached for all that the streams of the client go over.
func (w *pathWatch) detached() (detached, known bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.moves || w.acks { // UDP sockets are watched themselves, see serverPacketConn
		return false, true
	}
	for conn := range w.sockets {
		if detached, known = N.Detached(conn.socket); !detached {
			return
		}
	}
	return
}

// deadSockets must be called with w.mu held.
func (w *pathWatch) deadSockets(d time.Duration) (count int) {
	for conn := range w.sockets {
		if N.Unacknowledged(conn.socket) >= d {
			count++
		} else if detached, _ := N.Detached(conn.socket); detached {
			count++
		}
	}
	return count
}

// unanswered is called when a stream ends that sent something at since, when the progress
// was seen.
func (w *pathWatch) unanswered(seen uint64, since time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.currentLocked() == seen && (w.seen != seen || since.Before(w.since)) {
		w.seen, w.since = seen, since
	}
}

// watchQUIC takes the latest measurement of the RTT for progress. Each packet that the peer
// acknowledges brings a new one. It also sends keepalives, which may still arrive when only
// the other direction is dead.
func (w *pathWatch) watchQUIC(conn *quic.Conn) {
	w.watchPackets(func() uint64 { return uint64(conn.ConnectionStats().LatestRTT) })
	w.watchBytes(func() uint64 { return conn.ConnectionStats().BytesReceived })
}

func (w *pathWatch) watchPackets(received func() uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.received, w.lastReceived = received, 0
	w.acks = true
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
	return w.watchConnOver(conn, conn)
}

// watchConnOver is for a conn that doesn't tell the TCP connection that it is over.
func (w *pathWatch) watchConnOver(conn, socket net.Conn) net.Conn {
	w.progress.Add(1)
	w.mu.Lock()
	w.latest = conn // not its address, a tunnel over HTTP moves from one connection to another
	w.mu.Unlock()
	c := &watchedConn{Conn: conn, watch: w, socket: socket}
	w.addSocket(c)
	return c
}

// watchMuxConn also takes the client as stalled when only this connection is. It is for
// protocols where the peer reacts to every stream on the connection of that stream.
func (w *pathWatch) watchMuxConn(conn net.Conn) net.Conn {
	w.progress.Add(1)
	c := &watchedConn{Conn: conn, watch: w, activity: &connActivity{local: conn.LocalAddr()}, socket: conn}
	w.addActivity(c.activity)
	w.addSocket(c)
	return c
}

// watchSession is watchMuxConn for a session over a conn from watchPacketConn. The caller
// tells what it reads and writes, as that includes keepalives.
func (w *pathWatch) watchSession() (read, written, closed func()) {
	a := &connActivity{}
	w.addActivity(a)
	return func() { a.reads.Add(1) }, func() { a.writes.Add(1) }, func() { w.removeActivity(a) }
}

func (w *pathWatch) watchMuxPacketConn(conn net.PacketConn) net.PacketConn {
	w.progress.Add(1)
	c := &watchedPacketConn{PacketConn: conn, watch: w, activity: &connActivity{}}
	w.addActivity(c.activity)
	return c
}

// localAddr returns an address of this host that all streams of the client leave from, or
// nil if that isn't known or differs.
func (w *pathWatch) localAddr() net.Addr {
	w.mu.Lock()
	defer w.mu.Unlock()
	var local net.Addr
	if w.latest != nil {
		local = w.latest.LocalAddr()
	}
	for conn := range w.conns {
		if !hasIP(conn.local) || local != nil && !tcpIP(local).Equal(tcpIP(conn.local)) {
			return nil
		}
		local = conn.local
	}
	if !hasIP(local) {
		return nil
	}
	return local
}

func hasIP(addr net.Addr) bool {
	ip := tcpIP(addr)
	return len(ip) > 0 && !ip.IsUnspecified()
}

func tcpIP(addr net.Addr) net.IP {
	if addr, ok := addr.(*net.TCPAddr); ok && addr != nil {
		return addr.IP
	}
	return nil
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

func (w *pathWatch) addSocket(c *watchedConn) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sockets == nil {
		w.sockets = map[*watchedConn]struct{}{}
	}
	w.sockets[c] = struct{}{}
}

func (w *pathWatch) removeSocket(c *watchedConn) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.sockets, c)
}

// watchPacketConn is for a QUIC connection, or one where the peer answers each packet as well.
func (w *pathWatch) watchPacketConn(conn net.PacketConn) net.PacketConn {
	w.progress.Add(1)
	w.mu.Lock()
	w.acks = true
	w.mu.Unlock()
	return &watchedPacketConn{PacketConn: conn, watch: w}
}

// watchedConn has no ReaderReplaceable: reads past it would not be counted.
type watchedConn struct {
	net.Conn
	watch    *pathWatch
	activity *connActivity // nil unless from watchMuxConn
	socket   net.Conn      // what Conn goes over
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
	c.watch.removeSocket(c)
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
