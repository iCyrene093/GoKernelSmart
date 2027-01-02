package outbound

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/common/clock"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"

	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

const (
	renewAfter       = 5 * time.Second // without an answer
	renewMaxInterval = time.Minute
	renewRetry       = 2 * time.Second // after a failed dial
	renewDialTimeout = 5 * time.Second
)

// renewingConn is a UDP connection that gets a new socket when nothing answers what is
// sent. The path of a socket can die for good (its interface is gone, a NAT or a
// firewall holds on to a stale entry) while a new one works. It is for tunnels whose
// server follows a client to another address, so nothing inside of them notices, not
// even when the server was only slow to answer.
type renewingConn struct {
	dial    func(ctx context.Context) (net.Conn, error)
	minSize int // of the packets that need an answer, unlike a keepalive

	enabled  atomic.Bool
	waiting  atomic.Bool  // for an answer
	renewAt  atomic.Int64 // in unix nanoseconds
	renewing atomic.Bool
	created  atomic.Int64 // when the socket was, in unix nanoseconds
	network  atomic.Int64 // the last change of the network before the socket, in unix nanoseconds

	mu          sync.Mutex
	conn        net.Conn
	closed      bool
	interval    time.Duration
	readBuffer  int
	writeBuffer int
}

func newRenewingConn(conn net.Conn, minSize int, dial func(ctx context.Context) (net.Conn, error)) *renewingConn {
	c := &renewingConn{conn: conn, minSize: minSize, dial: dial}
	c.created.Store(clock.Now().UnixNano())
	c.network.Store(iface.LastChange().UnixNano())
	return c
}

// enable starts it. The peer must be able to recognize the client from here on.
func (c *renewingConn) enable() { c.enabled.Store(true) }

func (c *renewingConn) current() net.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

func (c *renewingConn) Read(b []byte) (int, error) {
	for {
		conn := c.current()
		n, err := conn.Read(b)
		if err == nil {
			if c.waiting.Load() {
				c.waiting.Store(false)
			}
			return n, nil
		}
		c.mu.Lock()
		replaced := c.conn != conn && !c.closed
		c.mu.Unlock()
		if !replaced {
			return n, err
		}
	}
}

func (c *renewingConn) Write(b []byte) (int, error) {
	if c.enabled.Load() && len(b) >= c.minSize {
		c.sent(clock.Now())
	}
	conn := c.current()
	n, err := conn.Write(b)
	if err != nil && c.current() != conn {
		return len(b), nil // lost with the old socket
	}
	return n, err
}

func (c *renewingConn) sent(now time.Time) {
	// A socket may be bound to an interface that isn't connected anymore.
	if change := iface.LastChange().UnixNano(); change != c.network.Load() && c.renewing.CompareAndSwap(false, true) {
		c.network.Store(change)
		go func() {
			defer c.renewing.Store(false)
			c.renew(renewAfter)
		}()
		c.waiting.Store(true)
		return
	}
	if !c.waiting.Load() {
		c.mu.Lock()
		c.interval = renewAfter
		c.mu.Unlock()
		c.renewAt.Store(now.Add(renewAfter).UnixNano())
		c.waiting.Store(true)
		return
	}
	if now.UnixNano() >= c.renewAt.Load() && c.renewing.CompareAndSwap(false, true) {
		go func() {
			defer c.renewing.Store(false)
			c.mu.Lock()
			next := 3 * c.interval
			c.mu.Unlock()
			if next > renewMaxInterval {
				next = renewMaxInterval
			}
			c.noteAnswer(false) // the dial may find another address of the server then
			c.renew(next)
		}()
	}
}

// noteAnswer remembers whether the address of the server answers.
func (c *renewingConn) noteAnswer(answers bool) {
	if addr, ok := c.RemoteAddr().(*net.UDPAddr); ok {
		resolver.NoteAnswer(addr.AddrPort().Addr(), answers)
	}
}

// noteSilent is for a peer that is known to be silent, but maybe only for a short time at
// the address of a new socket.
func (c *renewingConn) noteSilent() {
	if clock.Now().UnixNano()-c.created.Load() >= int64(renewAfter) {
		c.noteAnswer(false)
	}
}

// renew gets a new socket, and the next one after next without an answer.
func (c *renewingConn) renew(next time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), renewDialTimeout)
	defer cancel()
	conn, err := c.dial(ctx)
	if err != nil {
		c.renewAt.Store(clock.Now().Add(renewRetry).UnixNano())
		return
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return
	}
	setUDPBuffers(conn, c.readBuffer, c.writeBuffer)
	old := c.conn
	c.conn = conn
	c.created.Store(clock.Now().UnixNano())
	c.interval = next
	c.renewAt.Store(clock.Now().Add(c.interval).UnixNano())
	c.mu.Unlock()
	_ = old.Close()
}

func setUDPBuffers(conn net.Conn, read, write int) {
	if c, ok := conn.(interface{ SetReadBuffer(int) error }); ok && read > 0 {
		_ = c.SetReadBuffer(read)
	}
	if c, ok := conn.(interface{ SetWriteBuffer(int) error }); ok && write > 0 {
		_ = c.SetWriteBuffer(write)
	}
}

func (c *renewingConn) SetReadBuffer(bytes int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readBuffer = bytes
	setUDPBuffers(c.conn, bytes, 0)
	return nil
}

func (c *renewingConn) SetWriteBuffer(bytes int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeBuffer = bytes
	setUDPBuffers(c.conn, 0, bytes)
	return nil
}

func (c *renewingConn) Close() error {
	c.mu.Lock()
	c.closed = true
	conn := c.conn
	c.mu.Unlock()
	return conn.Close()
}

func (c *renewingConn) LocalAddr() net.Addr                { return c.current().LocalAddr() }
func (c *renewingConn) RemoteAddr() net.Addr               { return c.current().RemoteAddr() }
func (c *renewingConn) SetDeadline(t time.Time) error      { return c.current().SetDeadline(t) }
func (c *renewingConn) SetReadDeadline(t time.Time) error  { return c.current().SetReadDeadline(t) }
func (c *renewingConn) SetWriteDeadline(t time.Time) error { return c.current().SetWriteDeadline(t) }

// renewingSocketConn is for a conn that is a socket, which its users can tell by this.
type renewingSocketConn struct{ *renewingConn }

func (c renewingSocketConn) SyscallConn() (syscall.RawConn, error) {
	if conn, ok := c.current().(syscall.Conn); ok {
		return conn.SyscallConn()
	}
	return nil, syscall.EINVAL
}

// wireGuardMinDataSize is that of a TCP SYN in the tunnel. A server answers packets with
// content within 10 seconds, but a keepalive not at all.
const wireGuardMinDataSize = 96

// renewingDialer dials the UDP connection of a WireGuard device. The device holds a lock
// meanwhile and sets no time limit: through a proxy whose server accepts the connection and
// then stays silent, nothing would be sent until the system gives up after many minutes.
type renewingDialer struct {
	N.Dialer
	onRenew func() // must not block
}

func (d renewingDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ctx, cancel := context.WithTimeout(ctx, renewDialTimeout)
	defer cancel()
	return d.Dialer.ListenPacket(ctx, destination)
}

func (d renewingDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, renewDialTimeout)
	defer cancel()
	conn, err := d.Dialer.DialContext(dialCtx, network, destination)
	if err != nil || N.NetworkName(network) != N.NetworkUDP {
		return conn, err
	}
	c := newRenewingConn(conn, wireGuardMinDataSize, func(ctx context.Context) (net.Conn, error) {
		if d.onRenew != nil {
			d.onRenew()
		}
		return d.Dialer.DialContext(ctx, network, destination)
	})
	c.enable()
	return c, nil
}
