package packet

import (
	"net"
	"net/netip"
	"sync/atomic"
	"time"

	"golang.org/x/net/ipv4"
)

// answerTime is how long a peer has to answer the first packet.
const answerTime = 2 * time.Second

// AnswerWatch notices whether the only peer of a socket answers. It reports true once when
// the peer does, and false when it doesn't for a while.
type AnswerWatch struct {
	report   func(answers bool)
	onClose  func() // may be nil
	answered atomic.Bool
	silent   atomic.Bool
	since    atomic.Int64 // when the first packet was sent, or 0
}

func NewAnswerWatch(report func(answers bool)) *AnswerWatch {
	return &AnswerWatch{report: report}
}

// Received is called after each read, with its result.
func (w *AnswerWatch) Received(n int) {
	if n > 0 && !w.answered.Load() && !w.answered.Swap(true) {
		w.report(true)
	}
}

// Sent is called for each write.
func (w *AnswerWatch) Sent() {
	if !w.answered.Load() && !w.silent.Load() && !w.since.CompareAndSwap(0, int64(time.Since(lenientEpoch))) {
		w.Check()
	}
}

// Check is called at the end.
func (w *AnswerWatch) Check() {
	since := time.Duration(w.since.Load())
	if since != 0 && time.Since(lenientEpoch)-since >= answerTime && !w.answered.Load() && !w.silent.Swap(true) {
		w.report(false)
	}
}

// OnClose sets what is called when the socket is closed, maybe more than once.
func (w *AnswerWatch) OnClose(f func()) { w.onClose = f }

func (w *AnswerWatch) closed() {
	w.Check()
	if w.onClose != nil {
		w.onClose()
	}
}

// NewAnswerPacketConn watches a socket. One from NewLenientPacketConn keeps its methods.
func NewAnswerPacketConn(pc net.PacketConn, watch *AnswerWatch) net.PacketConn {
	if udpConn, ok := pc.(*lenientUDPConn); ok {
		return &answerUDPConn{lenientUDPConn: udpConn, watch: watch}
	}
	return &answerPacketConn{PacketConn: pc, watch: watch}
}

type answerPacketConn struct {
	net.PacketConn
	watch *AnswerWatch
}

func (c *answerPacketConn) state() *outage {
	if conn, ok := c.PacketConn.(interface{ state() *outage }); ok {
		return conn.state()
	}
	return &outage{}
}

func (c *answerPacketConn) ReadFrom(b []byte) (n int, addr net.Addr, err error) {
	n, addr, err = c.PacketConn.ReadFrom(b)
	c.watch.Received(n)
	return
}

func (c *answerPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	c.watch.Sent()
	return c.PacketConn.WriteTo(b, addr)
}

func (c *answerPacketConn) Close() error {
	c.watch.closed()
	return c.PacketConn.Close()
}

func (c *answerPacketConn) SetReadBuffer(bytes int) error {
	if conn, ok := c.PacketConn.(interface{ SetReadBuffer(int) error }); ok {
		return conn.SetReadBuffer(bytes)
	}
	return nil
}

func (c *answerPacketConn) SetWriteBuffer(bytes int) error {
	if conn, ok := c.PacketConn.(interface{ SetWriteBuffer(int) error }); ok {
		return conn.SetWriteBuffer(bytes)
	}
	return nil
}

type answerUDPConn struct {
	*lenientUDPConn
	watch *AnswerWatch
}

func (c *answerUDPConn) Close() error {
	c.watch.closed()
	return c.lenientUDPConn.Close()
}

func (c *answerUDPConn) Read(b []byte) (n int, err error) {
	n, err = c.lenientUDPConn.Read(b)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadFrom(b []byte) (n int, addr net.Addr, err error) {
	n, addr, err = c.lenientUDPConn.ReadFrom(b)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadFromUDP(b []byte) (n int, addr *net.UDPAddr, err error) {
	n, addr, err = c.lenientUDPConn.ReadFromUDP(b)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadFromUDPAddrPort(b []byte) (n int, addr netip.AddrPort, err error) {
	n, addr, err = c.lenientUDPConn.ReadFromUDPAddrPort(b)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadMsgUDP(b, oob []byte) (n, oobn, flags int, addr *net.UDPAddr, err error) {
	n, oobn, flags, addr, err = c.lenientUDPConn.ReadMsgUDP(b, oob)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadMsgUDPAddrPort(b, oob []byte) (n, oobn, flags int, addr netip.AddrPort, err error) {
	n, oobn, flags, addr, err = c.lenientUDPConn.ReadMsgUDPAddrPort(b, oob)
	c.watch.Received(n)
	return
}

func (c *answerUDPConn) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	n, err := c.lenientUDPConn.ReadBatch(ms, flags)
	c.watch.Received(n)
	return n, err
}

func (c *answerUDPConn) WriteBatch(ms []ipv4.Message, flags int) (int, error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteBatch(ms, flags)
}

func (c *answerUDPConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteTo(b, addr)
}

func (c *answerUDPConn) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteToUDP(b, addr)
}

func (c *answerUDPConn) WriteToUDPAddrPort(b []byte, addr netip.AddrPort) (int, error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteToUDPAddrPort(b, addr)
}

func (c *answerUDPConn) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (n, oobn int, err error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteMsgUDP(b, oob, addr)
}

func (c *answerUDPConn) WriteMsgUDPAddrPort(b, oob []byte, addr netip.AddrPort) (n, oobn int, err error) {
	c.watch.Sent()
	return c.lenientUDPConn.WriteMsgUDPAddrPort(b, oob, addr)
}

// NewAnswerConn watches a connected socket.
func NewAnswerConn(conn net.Conn, watch *AnswerWatch) net.Conn {
	return &answerConn{Conn: conn, watch: watch}
}

type answerConn struct {
	net.Conn
	watch *AnswerWatch
}

func (c *answerConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.watch.Received(n)
	return n, err
}

func (c *answerConn) Write(b []byte) (int, error) {
	c.watch.Sent()
	return c.Conn.Write(b)
}

func (c *answerConn) Close() error {
	c.watch.closed()
	return c.Conn.Close()
}
