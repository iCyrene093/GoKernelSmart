package outbound

import (
	"fmt"
	"net"
	"net/netip"

	"github.com/metacubex/mihomo/common/atomic"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/bufio"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/network"
)

// datagramSocket carries the datagrams of a protocol that decodes each one on its
// own. It remembers whether the last read failed, which tells a broken socket from
// a datagram that can't be decoded. It has no Upstream method, because reads that
// bypass it would go unnoticed.
type datagramSocket struct {
	network.NetPacketConn
	failed  atomic.Bool
	answers *N.AnswerWatch
}

func newDatagramSocket(pc net.PacketConn, server netip.Addr) *datagramSocket {
	return &datagramSocket{NetPacketConn: bufio.NewPacketConn(pc), answers: watchAnswers(server)}
}

func (s *datagramSocket) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	s.answers.Sent()
	return s.NetPacketConn.WriteTo(p, addr)
}

func (s *datagramSocket) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	s.answers.Sent()
	return s.NetPacketConn.WritePacket(buffer, destination)
}

func (s *datagramSocket) Close() error {
	s.answers.Check()
	return s.NetPacketConn.Close()
}

func (s *datagramSocket) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	n, addr, err = s.NetPacketConn.ReadFrom(p)
	s.answers.Received(n)
	s.failed.Store(err != nil)
	return
}

func (s *datagramSocket) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	destination, err = s.NetPacketConn.ReadPacket(buffer)
	s.answers.Received(buffer.Len())
	s.failed.Store(err != nil)
	return
}

// datagramPacketConn drops datagrams that can't be decoded. Networks duplicate and
// damage some, and an error would end the session with everything on it. For a QUIC
// connection through this proxy those are all of its streams.
type datagramPacketConn struct {
	N.EnhancePacketConn // the decoder, reads from socket
	socket              *datagramSocket
}

func newDatagramPacketConn(decoder net.PacketConn, socket *datagramSocket) net.PacketConn {
	return &datagramPacketConn{EnhancePacketConn: N.NewEnhancePacketConn(decoder), socket: socket}
}

// Detached is for N.Detached.
func (c *datagramPacketConn) Detached() (detached, known bool) {
	return N.Detached(c.socket.NetPacketConn)
}

func (c *datagramPacketConn) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	for {
		data, put, addr, err = c.waitReadFrom()
		if err == nil || c.socket.failed.Load() {
			return
		}
		if put != nil {
			put()
		}
		log.Debugln("[UDP] drop a packet that can't be decoded: %s", err.Error())
	}
}

func (c *datagramPacketConn) waitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	defer func() {
		if r := recover(); r != nil {
			data, put, addr, err = nil, nil, nil, fmt.Errorf("malformed packet: %v", r)
		}
	}()
	return c.EnhancePacketConn.WaitReadFrom()
}

// ReadFrom doesn't decode in p. An encoded datagram is larger than its payload, so it
// may not fit even though p is large enough for the payload, as with QUIC.
func (c *datagramPacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	data, put, addr, err := c.WaitReadFrom()
	if err != nil {
		return 0, nil, err
	}
	n = copy(p, data)
	if put != nil {
		put()
	}
	return n, addr, nil
}
