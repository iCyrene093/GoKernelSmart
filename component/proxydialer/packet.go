package proxydialer

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/once"
	"github.com/metacubex/mihomo/common/pool"
	C "github.com/metacubex/mihomo/constant"

	jlsquic "github.com/metacubex/jls-quic-go"
	"github.com/metacubex/quic-go"
)

const (
	packetQueueSize = 16
	// packetWriteTimeout is how long the proxy may take no packet before they get dropped.
	// Until then the sender waits, which slows it down to what the proxy can take.
	packetWriteTimeout = time.Second
)

// packetConn behaves like a socket for the protocol that runs on top of a proxy.
// QUIC closes a connection, with all of its streams, on any error it doesn't expect
// from one. It also relies on a write, and with it the end of a connection, not to
// block: many proxies send packets through a connection of their own, which takes no
// more of them for as long as its path is dead. A client couldn't even connect through
// another proxy then, as it waits for the end of the previous attempt.
type packetConn struct {
	C.PacketConn
	queue   chan queuedPacket
	start   sync.Once
	stalled atomic.Bool // nothing was taken for packetWriteTimeout
	err     atomic.Pointer[error]

	closeOnce  sync.Once
	closed     chan struct{}
	closeProxy func()
}

type queuedPacket struct {
	data []byte // from the pool
	addr net.Addr
}

// NewPacketConn is for a protocol that expects a socket.
func NewPacketConn(pc C.PacketConn) C.PacketConn {
	return &packetConn{
		PacketConn: pc,
		queue:      make(chan queuedPacket, packetQueueSize),
		closed:     make(chan struct{}),
		closeProxy: once.OnceFunc(func() { _ = pc.Close() }),
	}
}

// ReadFrom cuts what doesn't fit in p. Some proxies return an error for that, or
// need room in p for more than the payload.
func (c *packetConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	data, put, addr, err := c.PacketConn.WaitReadFrom()
	if err != nil {
		return 0, nil, err
	}
	n = copy(p, data)
	if put != nil {
		put()
	}
	return n, addr, nil
}

// WriteTo returns the error of an earlier packet, if there was one.
func (c *packetConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	if err := c.err.Swap(nil); err != nil {
		return 0, *err
	}
	c.start.Do(func() { go c.writeLoop() })

	packet := queuedPacket{data: pool.Get(len(p)), addr: addr}
	copy(packet.data, p)
	select {
	case c.queue <- packet:
		return len(p), nil
	default:
	}
	if !c.stalled.Load() {
		timer := time.NewTimer(packetWriteTimeout)
		defer timer.Stop()
		select {
		case c.queue <- packet:
			return len(p), nil
		case <-c.closed:
		case <-timer.C:
			c.stalled.Store(true)
		}
	}
	_ = pool.Put(packet.data)
	return len(p), nil
}

func (c *packetConn) writeLoop() {
	defer c.closeProxy()
	for {
		select {
		case packet := <-c.queue:
			c.write(packet)
		case <-c.closed:
			for { // the last packets may tell the peer that this is the end
				select {
				case packet := <-c.queue:
					c.write(packet)
				default:
					return
				}
			}
		}
	}
}

func (c *packetConn) write(packet queuedPacket) {
	_, err := c.PacketConn.WriteTo(packet.data, packet.addr)
	_ = pool.Put(packet.data)
	c.stalled.Store(false)
	if err != nil && !isTooLarge(err) { // a network drops what is too large
		c.err.Store(&err)
	}
}

// Close doesn't wait for the proxy, which may have to send something for it too.
func (c *packetConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.start.Do(func() { go c.closeProxy() }) // without writeLoop
		if c.stalled.Load() {
			go c.closeProxy()
		} else {
			time.AfterFunc(packetWriteTimeout, c.closeProxy)
		}
	})
	return nil
}

func isTooLarge(err error) bool {
	var quicErr *quic.DatagramTooLargeError
	var jlsErr *jlsquic.DatagramTooLargeError
	return errors.As(err, &quicErr) || errors.As(err, &jlsErr)
}
