package packet

import (
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"time"

	"golang.org/x/net/ipv4"
)

// outageTolerance is how long a lenient socket may be unable to send before it says so.
// Most of its users give up after about as long without an answer.
const outageTolerance = 30 * time.Second

var lenientEpoch = time.Now()

// NewLenientPacketConn returns pc for protocols that send lost packets again themselves,
// such as QUIC.
//
// These close a connection with all its streams as soon as a single packet can't be sent.
// This also happens when the network is gone for a moment, or when a queue of the system
// is full. TCP connections survive that, so such packets count as lost here.
//
// The errors are returned until the first packet was sent, as then there is nothing to
// lose yet, and when they don't end.
func NewLenientPacketConn(pc net.PacketConn) net.PacketConn {
	if udpConn, isUDPConn := pc.(*net.UDPConn); isUDPConn {
		return &lenientUDPConn{UDPConn: udpConn, batch: ipv4.NewPacketConn(udpConn)}
	}
	return &lenientPacketConn{PacketConn: pc}
}

// NewLenientConn is NewLenientPacketConn for a connected socket.
func NewLenientConn(conn net.Conn) net.Conn {
	return &lenientConn{Conn: conn}
}

// IsPacketLost reports whether err means that a socket couldn't send this packet, but may
// send later ones.
func IsPacketLost(err error) bool {
	return errors.Is(err, errMessageTooLong) || isOutage(err)
}

func isOutage(err error) bool {
	for _, errno := range outageErrors {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}

type outage struct {
	used  atomic.Bool
	since atomic.Int64 // first failure after the last packet that was sent, or 0
}

// hides reports whether the packet counts as lost in spite of the error.
func (o *outage) hides(err error, now time.Duration) bool {
	if err == nil {
		if !o.used.Load() {
			o.used.Store(true)
		}
		if o.since.Load() != 0 {
			o.since.Store(0)
		}
		return false
	}
	if !o.used.Load() || !isOutage(err) {
		return false
	}
	o.since.CompareAndSwap(0, int64(now))
	return now-time.Duration(o.since.Load()) < outageTolerance
}

func (o *outage) state() *outage { return o }

// ReplaceLenient tells a new socket that it replaces the one of a running connection, which
// would otherwise end when this happens during an outage.
func ReplaceLenient(old, new net.PacketConn) {
	from, ok := old.(interface{ state() *outage })
	if !ok {
		return
	}
	if to, ok := new.(interface{ state() *outage }); ok {
		from, to := from.state(), to.state()
		to.since.Store(from.since.Load())
		to.used.Store(from.used.Load())
	}
}

func (o *outage) wrote(n int, err error, b []byte) (int, error) {
	if o.hides(err, time.Since(lenientEpoch)) {
		return len(b), nil
	}
	return n, err
}

type lenientConn struct {
	net.Conn
	outage
}

func (c *lenientConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	return c.wrote(n, err, b)
}

type lenientPacketConn struct {
	net.PacketConn
	outage
}

func (c *lenientPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(b, addr)
	return c.wrote(n, err, b)
}

// lenientUDPConn keeps all that quic-go and kcp-go look for to send and receive faster.
type lenientUDPConn struct {
	*net.UDPConn
	batch *ipv4.PacketConn // also for IPv6
	outage
}

func (c *lenientUDPConn) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	return c.batch.ReadBatch(ms, flags)
}

func (c *lenientUDPConn) WriteBatch(ms []ipv4.Message, flags int) (int, error) {
	n, err := c.batch.WriteBatch(ms, flags)
	if c.hides(err, time.Since(lenientEpoch)) {
		return len(ms), nil
	}
	return n, err
}

func (c *lenientUDPConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := c.UDPConn.WriteTo(b, addr)
	return c.wrote(n, err, b)
}

func (c *lenientUDPConn) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	n, err := c.UDPConn.WriteToUDP(b, addr)
	return c.wrote(n, err, b)
}

func (c *lenientUDPConn) WriteToUDPAddrPort(b []byte, addr netip.AddrPort) (int, error) {
	n, err := c.UDPConn.WriteToUDPAddrPort(b, addr)
	return c.wrote(n, err, b)
}

// quic-go always answers by the interface that the first packet of a connection came from. That
// is given up when it doesn't work anymore, as a new one may have the same address.
func (c *lenientUDPConn) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (n, oobn int, err error) {
	n, oobn, err = c.UDPConn.WriteMsgUDP(b, oob, addr)
	if err != nil {
		if oob := withoutInterface(oob, err); oob != nil {
			n, oobn, err = c.UDPConn.WriteMsgUDP(b, oob, addr)
		}
	}
	n, err = c.wrote(n, err, b)
	return
}

func (c *lenientUDPConn) WriteMsgUDPAddrPort(b, oob []byte, addr netip.AddrPort) (n, oobn int, err error) {
	n, oobn, err = c.UDPConn.WriteMsgUDPAddrPort(b, oob, addr)
	if err != nil {
		if oob := withoutInterface(oob, err); oob != nil {
			n, oobn, err = c.UDPConn.WriteMsgUDPAddrPort(b, oob, addr)
		}
	}
	n, err = c.wrote(n, err, b)
	return
}
