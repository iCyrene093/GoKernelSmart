package outbound

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/sing/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPathWatch(t *testing.T) {
	now := time.Now()
	later := now.Add(stallTimeout)

	w := &pathWatch{}
	assert.False(t, w.stalled(now))
	assert.False(t, w.stalled(later), "never connected")

	w.progress.Add(1)
	assert.False(t, w.stalled(now))
	assert.False(t, w.stalled(later.Add(-1)))
	assert.True(t, w.stalled(later))

	w.progress.Add(1)
	assert.False(t, w.stalled(later.Add(time.Hour)), "first stream after a pause")
	assert.False(t, w.stalled(later.Add(time.Hour+time.Second)))

	received := uint64(3)
	w = &pathWatch{}
	w.watchPackets(func() uint64 { return received })
	assert.False(t, w.stalled(now))
	received++
	assert.False(t, w.stalled(later))
	assert.True(t, w.stalled(later.Add(stallTimeout)))
}

func TestPathWatchConn(t *testing.T) {
	w := &pathWatch{}
	left, right := net.Pipe()
	defer right.Close()
	conn := w.watchConn(left)
	defer conn.Close()
	assert.EqualValues(t, 1, w.progress.Load())
	go right.Write([]byte("x"))
	_, err := conn.Read(make([]byte, 1))
	require.NoError(t, err)
	assert.EqualValues(t, 2, w.progress.Load())
}

// One connection that works must not hide another one that doesn't.
func TestPathWatchMuxConn(t *testing.T) {
	w := &pathWatch{}
	dial := func() (net.Conn, net.Conn) {
		left, right := net.Pipe()
		t.Cleanup(func() { _ = right.Close() })
		go func() { _, _ = io.Copy(io.Discard, right) }()
		return w.watchMuxConn(left), right
	}
	alive, peer := dial()
	dead, _ := dial()
	idle, _ := dial()
	defer idle.Close()
	write := func(conn net.Conn) {
		_, err := conn.Write([]byte("x"))
		require.NoError(t, err)
	}
	now := time.Now()
	assert.False(t, w.stalled(now))
	write(dead)
	for i := 1; i < 5; i++ {
		write(alive)
		go peer.Write([]byte("x"))
		_, err := alive.Read(make([]byte, 1))
		require.NoError(t, err)
		assert.False(t, w.stalled(now.Add(time.Duration(i)*time.Second)))
	}
	assert.True(t, w.stalled(now.Add(stallTimeout)))
	require.NoError(t, dead.Close())
	assert.False(t, w.stalled(now.Add(stallTimeout)), "the others are fine")

	write(alive)
	go peer.Write([]byte("x"))
	_, err := alive.Read(make([]byte, 1))
	require.NoError(t, err)
	write(alive) // the end of a stream, nobody answers that
	assert.False(t, w.stalled(now.Add(time.Hour)), "first stream after a pause")
}

type testClient struct {
	watch  *pathWatch
	closed int
}

func (c *testClient) dial() (net.Conn, error) {
	c.watch.progress.CompareAndSwap(0, 1)
	conn, _ := net.Pipe()
	return conn, nil
}

func newTestSharedClient(t *testing.T) (*sharedClient[*testClient], *[]*testClient) {
	clients := &[]*testClient{}
	s, err := newSharedClient(func(watch *pathWatch) (*testClient, error) {
		c := &testClient{watch: watch}
		*clients = append(*clients, c)
		return c, nil
	}, func(c *testClient) error {
		c.closed++
		return nil
	})
	require.NoError(t, err)
	return s, clients
}

// stall makes the last stream look like it was opened long ago.
func stall(s *sharedClient[*testClient]) {
	s.current.watch.since = s.current.watch.since.Add(-stallTimeout)
}

func TestSharedClientReplacesStalled(t *testing.T) {
	s, clients := newTestSharedClient(t)
	dial := func() net.Conn {
		conn, err := s.Dial(context.Background(), (*testClient).dial)
		require.NoError(t, err)
		return conn
	}
	a, b := dial(), dial()
	require.Len(t, *clients, 1)
	stall(s)
	c := dial()
	require.Len(t, *clients, 2)
	old, current := (*clients)[0], (*clients)[1]

	require.NoError(t, a.Close())
	require.NoError(t, a.Close())
	assert.Zero(t, old.closed, "a stream is left")
	require.NoError(t, b.Close())
	assert.Equal(t, 1, old.closed)

	require.NoError(t, c.Close())
	assert.Zero(t, current.closed, "the current client stays")
	_ = dial().Close()
	stall(s)
	_ = dial().Close()
	assert.Equal(t, 1, current.closed, "without streams it is closed at once")
}

// The session of an application that gets no answer is opened again after a while.
func TestSharedClientReplacesUnanswered(t *testing.T) {
	for _, answered := range []bool{false, true} {
		s, clients := newTestSharedClient(t)
		dial := func() *leasedConn {
			conn, err := s.DialForPackets(context.Background(), func(c *testClient) (net.Conn, error) {
				left, right := net.Pipe()
				go func() { _, _ = io.Copy(io.Discard, right) }()
				c.watch.progress.CompareAndSwap(0, 1)
				return left, nil
			})
			require.NoError(t, err)
			return conn.(*leasedConn)
		}
		conn := dial()
		s.current.watch.progress.Add(1) // the session worked
		_, err := conn.Write([]byte("x"))
		require.NoError(t, err)
		conn.silence.since = conn.silence.since.Add(-stallTimeout)
		if answered {
			s.current.watch.progress.Add(1)
		}
		require.NoError(t, conn.Close())
		_ = dial().Close()
		if answered {
			require.Len(t, *clients, 1)
		} else {
			require.Len(t, *clients, 2)
		}
	}
}

func TestSharedClientLimit(t *testing.T) {
	s, clients := newTestSharedClient(t)
	for i := 0; i < 2*maxRetiredClients; i++ {
		for j := 0; j < 2; j++ {
			_, err := s.Dial(context.Background(), (*testClient).dial)
			require.NoError(t, err)
		}
		stall(s)
	}
	assert.Len(t, *clients, maxRetiredClients+1)
	require.NoError(t, s.Close())
	require.NoError(t, s.Close())
	for _, c := range *clients {
		assert.Equal(t, 1, c.closed)
	}
	_, err := s.Dial(context.Background(), (*testClient).dial)
	assert.ErrorIs(t, err, net.ErrClosed)
}

// A stream that nobody reads keeps a part of the window that all streams share.
func TestSharedClientReplacesExhausted(t *testing.T) {
	s, clients := newTestSharedClient(t)
	defer s.Close()
	dial := func() *leasedConn {
		conn, err := s.Dial(context.Background(), (*testClient).dial)
		require.NoError(t, err)
		s.current.watch.progress.Add(1) // the path works
		return conn.(*leasedConn)
	}
	old := s.current
	block := func(conn *leasedConn) {
		go conn.Write([]byte("x"))
		require.Eventually(t, func() bool { return s.current.streams.Stuck(time.Millisecond) > 0 }, 5*time.Second, time.Millisecond)
	}
	blocked := dial()
	block(blocked)
	require.Same(t, old, func() any { dial(); return s.current }(), "not for long enough")

	// From here on, they are stuck for long.
	s.avoidAfter, s.giveUpAfter = time.Millisecond, time.Millisecond
	for i := 0; i < maxRetiredClients-1; i++ {
		block(dial())
	}
	require.Len(t, *clients, maxRetiredClients)
	require.Len(t, s.retired, maxRetiredClients-1)
	block(dial())
	require.Len(t, s.retired, maxRetiredClients)
	for _, c := range *clients {
		require.Zero(t, c.closed, "streams that are stuck may go on")
	}

	// The first client still has a stream that isn't stuck, unlike the others.
	dial()
	closed := 0
	for _, c := range *clients {
		closed += c.closed
	}
	require.Equal(t, 1, closed)
	require.Zero(t, (*clients)[0].closed)
	require.Len(t, s.retired, maxRetiredClients)
}

func TestSharedClientFailedDial(t *testing.T) {
	s, _ := newTestSharedClient(t)
	failed := errors.New("failed")
	_, err := s.Dial(context.Background(), func(*testClient) (net.Conn, error) { return nil, failed })
	assert.ErrorIs(t, err, failed)
	_, err = s.ListenPacket(context.Background(), func(*testClient) (net.PacketConn, error) { return nil, failed })
	assert.ErrorIs(t, err, failed)
	assert.Zero(t, s.current.refs)
}

func TestSharedClientConcurrent(t *testing.T) {
	s, clients := newTestSharedClient(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				conn, err := s.Dial(context.Background(), (*testClient).dial)
				if err != nil {
					t.Error(err)
					return
				}
				if j%20 == 0 {
					s.mu.Lock()
					w := &s.current.watch
					s.mu.Unlock()
					w.mu.Lock()
					w.since = w.since.Add(-stallTimeout)
					w.mu.Unlock()
				}
				_ = conn.Close()
			}
		}()
	}
	wg.Wait()
	require.NoError(t, s.Close())
	for _, c := range *clients {
		assert.Equal(t, 1, c.closed)
	}
}

func TestWatchedConnUpstream(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	conn, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	watched := (&pathWatch{}).watchConn(conn)
	_, ok := common.Cast[syscall.Conn](watched) // for the brutal of sing-mux
	assert.True(t, ok)
	assert.Same(t, watched, N.UnwrapReader(watched), "reads must be counted")
}

func TestSharedClientReplacedAfterNetworkChange(t *testing.T) {
	s, clients := newTestSharedClient(t)
	iface.NotifyChange()
	a, err := s.Dial(context.Background(), (*testClient).dial)
	require.NoError(t, err)
	require.Len(t, *clients, 1, "had no connection yet")
	b, err := s.Dial(context.Background(), (*testClient).dial)
	require.NoError(t, err)
	require.Len(t, *clients, 1)
	time.Sleep(time.Millisecond)
	iface.NotifyChange()
	for i := 0; i < 2; i++ {
		c, err := s.Dial(context.Background(), (*testClient).dial)
		require.NoError(t, err)
		defer c.Close()
		require.Len(t, *clients, 2, "once for each change")
	}
	require.Zero(t, (*clients)[0].closed, "its streams go on")
	_ = a.Close()
	_ = b.Close()
	require.Equal(t, 1, (*clients)[0].closed)
}

func TestSharedClientReplacesIdleAtLimit(t *testing.T) {
	s, clients := newTestSharedClient(t)
	defer s.Close()
	dial := func() net.Conn {
		conn, err := s.Dial(context.Background(), (*testClient).dial)
		require.NoError(t, err)
		return conn
	}
	// Keep each retired client busy across successive network changes.
	for i := 0; i < maxRetiredClients; i++ {
		defer dial().Close()
		iface.NotifyChange()
	}
	require.NoError(t, dial().Close())
	require.Len(t, s.retired, maxRetiredClients)
	old := s.current.client
	iface.NotifyChange()
	require.NoError(t, dial().Close())
	require.NotSame(t, old, s.current.client)
	require.Equal(t, 1, old.closed)
	require.Len(t, s.retired, maxRetiredClients)
	for _, c := range (*clients)[:maxRetiredClients] {
		require.Zero(t, c.closed)
	}
}

// Streams of some multiplexers don't know their address.
func TestLeasedConnLocalAddr(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	dial := func() net.Conn {
		conn, err := net.Dial("tcp", l.Addr().String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	stream, _ := net.Pipe()
	w := &pathWatch{}
	leased := &leasedConn{ExtendedConn: N.NewExtendedConn(stream), silence: silence{watch: w}, release: func() {}}
	require.Equal(t, stream.LocalAddr(), leased.LocalAddr())

	conn := w.watchMuxConn(dial())
	require.Equal(t, conn.LocalAddr(), leased.LocalAddr())
	other := w.watchMuxConn(&addrConn{Conn: dial(), local: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1}})
	require.Equal(t, stream.LocalAddr(), leased.LocalAddr(), "on which of them is not known")
	require.NoError(t, conn.Close())
	require.Equal(t, other.LocalAddr(), leased.LocalAddr())
	require.NoError(t, other.Close())
	require.Equal(t, stream.LocalAddr(), leased.LocalAddr())

	tunnel := &addrConn{Conn: dial(), local: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1}}
	_ = w.watchConn(tunnel)
	require.Equal(t, tunnel.local, leased.LocalAddr())
	tunnel.local = &net.TCPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 1}
	require.Equal(t, tunnel.local, leased.LocalAddr(), "it took another connection")

	direct := dial()
	leased.ExtendedConn = N.NewExtendedConn(direct)
	require.Equal(t, direct.LocalAddr(), leased.LocalAddr())
}

type addrConn struct {
	net.Conn
	local net.Addr
}

func (c *addrConn) LocalAddr() net.Addr { return c.local }

func TestLeasedConnCountsReads(t *testing.T) {
	for _, read := range []bool{false, true} {
		var received atomic.Uint64
		shared, err := newSharedClient(func(watch *pathWatch) (int, error) {
			watch.watchBytes(received.Load)
			return 0, nil
		}, func(int) error { return nil })
		require.NoError(t, err)
		watch := &shared.current.watch
		now, starved := time.Now(), false
		for i := 0; i < 20; i++ {
			received.Add(10000) // acknowledgements and UDP
			now = now.Add(time.Second)
			starved = starved || watch.starving(now)
			conn, err := shared.Dial(context.Background(), func(int) (net.Conn, error) {
				local, remote := net.Pipe()
				go remote.Write([]byte("x"))
				return local, nil
			})
			require.NoError(t, err)
			require.Same(t, conn, N.UnwrapReader(conn), "a relay would hide the reads")
			if read {
				_, err = conn.Read(make([]byte, 1))
				require.NoError(t, err)
			}
			_ = conn.Close()
		}
		require.Equal(t, !read, starved)
		require.NoError(t, shared.Close())
	}
}

// The peer allows a few streams on each connection.
func TestSharedClientStreamLimit(t *testing.T) {
	const limit = minMaxStreams + 10
	s, clients := newTestSharedClient(t)
	open := map[*testClient]int{}
	refused := 0
	dial := func() (net.Conn, *testClient) {
		var client *testClient
		conn, err := s.Dial(context.Background(), func(c *testClient) (net.Conn, error) {
			if open[c] == limit {
				refused++
				return nil, N.ErrStreamLimit
			}
			open[c]++
			client = c
			return c.dial()
		})
		require.NoError(t, err)
		return conn, client
	}
	var conns []net.Conn
	for i := 0; i < 10*limit; i++ {
		conn, _ := dial()
		conns = append(conns, conn)
	}
	require.Len(t, *clients, 10)
	require.Equal(t, 1, refused, "the limit is known after the first time")
	require.Len(t, s.full, 9)

	// Streams of a full client ended, it is used again.
	for _, conn := range conns[limit : 2*limit-5] {
		require.NoError(t, conn.Close())
		open[(*clients)[1]]--
	}
	conn, client := dial()
	require.Same(t, (*clients)[1], client)
	conns = append(conns, conn)
	require.Len(t, *clients, 10)

	// Not when its path may be dead like that of the current one.
	for i := 0; i < limit; i++ {
		conn, _ := dial()
		conns = append(conns, conn)
	}
	require.Len(t, *clients, 11)
	for _, conn := range conns[:limit-5] {
		require.NoError(t, conn.Close())
		open[(*clients)[0]]--
	}
	dial()
	stall(s)
	dial()
	require.Len(t, *clients, 12)
	for i := 0; i < limit; i++ {
		_, client := dial()
		require.NotSame(t, (*clients)[0], client)
	}
	for _, conn := range conns[limit-5 : limit] {
		require.Zero(t, (*clients)[0].closed)
		require.NoError(t, conn.Close())
	}
	require.Equal(t, 1, (*clients)[0].closed)

	require.NoError(t, s.Close())
	for _, c := range *clients {
		require.Equal(t, 1, c.closed)
	}
}

// Another connection is no help for the first stream, and a few streams don't tell the limit.
func TestSharedClientLowStreamLimit(t *testing.T) {
	s, clients := newTestSharedClient(t)
	dials := 0
	_, err := s.Dial(context.Background(), func(c *testClient) (net.Conn, error) {
		dials++
		return nil, &quic.StreamLimitReachedError{}
	})
	require.Error(t, err)
	require.Equal(t, 1, dials)
	require.Len(t, *clients, 1)

	_, err = s.Dial(context.Background(), (*testClient).dial)
	require.NoError(t, err)
	_, err = s.Dial(context.Background(), func(c *testClient) (net.Conn, error) {
		if c == (*clients)[0] {
			return nil, &quic.StreamLimitReachedError{}
		}
		return c.dial()
	})
	require.NoError(t, err)
	require.Len(t, *clients, 2)
	require.Zero(t, s.maxStreams)
}

// Streams refused at the same time counted for each other, so that the limit looked higher
// than it is and later streams had to wait for their refusal as well.
func TestSharedClientStreamLimitBurst(t *testing.T) {
	t.Parallel()
	const limit, count = 100, 1000
	s, _ := newTestSharedClient(t)
	var mu sync.Mutex
	open, refused := map[*testClient]int{}, 0
	dial := func() error {
		_, err := s.Dial(context.Background(), func(c *testClient) (net.Conn, error) {
			mu.Lock()
			if open[c] < limit {
				open[c]++
				mu.Unlock()
				conn, _ := net.Pipe()
				return conn, nil
			}
			refused++
			mu.Unlock()
			time.Sleep(50 * time.Millisecond)
			return nil, N.ErrStreamLimit
		})
		return err
	}
	var wg sync.WaitGroup
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- dial()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, count-limit, refused, "each only once")
	require.Equal(t, limit, s.maxStreams)
	for i := 0; i < limit+1; i++ {
		require.NoError(t, dial())
	}
	require.Equal(t, count-limit, refused)
}

func TestPathWatchDead(t *testing.T) {
	w := &pathWatch{}
	require.False(t, w.dead(time.Second, false), "without a connection")

	pipe := func() net.Conn {
		c, _ := net.Pipe()
		return c
	}
	silent := &silentPeerConn{}
	conn, mux := w.watchConn(pipe()), w.watchMuxConn(pipe())
	require.False(t, w.dead(time.Second, false), "nothing known about the connections")
	other := w.watchConnOver(pipe(), silent)
	require.False(t, w.dead(time.Second, false))
	silent.since.Store(int64(time.Second))
	require.True(t, w.dead(time.Second, false), "the peer acknowledges nothing on one of them")
	require.False(t, w.dead(2*time.Second, false))
	require.False(t, w.dead(time.Second, true), "the others may work")
	require.False(t, w.stalled(time.Now()))
	silent.since.Store(int64(stallTimeout))
	require.True(t, w.stalled(time.Now()))
	for _, c := range []net.Conn{conn, mux, other} {
		_ = c.Close()
	}
	require.Empty(t, w.sockets)
	require.False(t, w.dead(time.Second, false), "closed")

	w.watchPackets(func() uint64 { return 1 })
	require.True(t, w.dead(time.Second, false), "QUIC acknowledges each packet")
	require.False(t, w.dead(time.Second, true))
}

type silentPeerConn struct {
	net.Conn
	since atomic.Int64
}

func (c *silentPeerConn) Unacknowledged() time.Duration { return time.Duration(c.since.Load()) }

type boundDialer struct{ C.Dialer }

func (boundDialer) InterfaceTo(netip.Addr) string { return "test-if" }

func TestServerPacketConnInterface(t *testing.T) {
	listen := func() net.PacketConn {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		return pc
	}
	lost := func(link iface.Link, _ net.PacketConn) bool { return link == iface.Link{Name: "test-if", Is4: true} }
	server := netip.MustParseAddr("192.0.2.1")

	_ = serverPacketConn(boundDialer{}, listen(), server).Close()
	require.Zero(t, iface.CloseSockets(lost), "forgotten when closed")

	pc := serverPacketConn(boundDialer{}, listen(), server)
	defer pc.Close()
	require.Equal(t, 1, iface.CloseSockets(lost))
	_, _, err := pc.ReadFrom(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
}
