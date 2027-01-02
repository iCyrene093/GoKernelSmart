package tunnel

import (
	"net"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestUnansweredPackets(t *testing.T) {
	// send returns after how long the session is renewed, 0 for not at all
	send := func(interval, limit time.Duration, received func(at time.Duration) int64) time.Duration {
		var u unansweredPackets
		start := time.Now()
		for at := time.Duration(0); at <= limit; at += interval {
			if u.sent(start.Add(at), received(at)) {
				return at
			}
		}
		return 0
	}
	silentAfter := func(end time.Duration) func(at time.Duration) int64 {
		return func(at time.Duration) int64 {
			if at > end {
				at = end
			}
			return 1 + int64(at)
		}
	}
	never := func(time.Duration) int64 { return 0 }

	require.Zero(t, send(time.Second, time.Hour, silentAfter(time.Hour)), "answered")
	require.Equal(t, 40*time.Second, send(time.Second, time.Hour, silentAfter(10*time.Second)), "path died")
	require.Equal(t, 40*time.Second, send(5*time.Second, time.Hour, silentAfter(10*time.Second)), "handshake retries")
	require.Zero(t, send(15*time.Second, time.Hour, silentAfter(0)), "keepalives")
	require.Zero(t, send(25*time.Second, time.Hour, never), "keepalives only")
	require.Equal(t, unansweredTimeoutOneWay, send(time.Second, time.Hour, never), "one way")
}

func TestFailingPackets(t *testing.T) {
	var u unansweredPackets
	start := time.Now()
	at := func(d time.Duration) time.Time { return start.Add(d) }
	require.False(t, u.failed(at(0), 1))
	require.False(t, u.failed(at(unansweredFailing-1), 1))
	require.True(t, u.failed(at(unansweredFailing), 1))
	require.False(t, u.failed(at(unansweredFailing), 2), "still receives")
	require.False(t, u.failed(at(2*unansweredFailing-1), 2))
	u.failingSince = time.Time{} // one was sent
	require.False(t, u.failed(at(2*unansweredFailing), 2))
	require.True(t, u.failed(at(3*unansweredFailing), 2))
}

type stuckPacketConn struct {
	C.PacketConn
	once    sync.Once
	writing chan struct{}
	ended   chan struct{}
}

func (c *stuckPacketConn) WriteTo(b []byte, _ net.Addr) (int, error) {
	c.once.Do(func() { close(c.writing) })
	<-c.ended
	return 0, net.ErrClosed
}

func (c *stuckPacketConn) SetReadDeadline(time.Time) error {
	close(c.ended)
	return nil
}

type testPacket struct {
	C.PacketAdapter
	metadata C.Metadata
}

func (p *testPacket) Data() []byte          { return []byte("x") }
func (p *testPacket) Drop()                 {}
func (p *testPacket) Metadata() *C.Metadata { return &p.metadata }

func TestStuckWriteEndsSession(t *testing.T) {
	conn := &stuckPacketConn{writing: make(chan struct{}), ended: make(chan struct{})}
	sender := newPacketSender().(*packetSender)
	defer sender.Close()
	go sender.Process(conn, nil)
	packet := &testPacket{metadata: C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 1}}
	sender.Send(packet)
	<-conn.writing
	sender.Send(packet)
	select {
	case <-conn.ended:
		t.Fatal("ended too early")
	case <-time.After(50 * time.Millisecond):
	}
	sender.writing.Store(time.Now().Add(-unansweredTimeout).UnixNano())
	sender.Send(packet)
	select {
	case <-conn.ended:
	case <-time.After(time.Second):
		t.Fatal("not ended")
	}
}

func TestStuckWriteAfterNetworkChange(t *testing.T) {
	conn := &stuckPacketConn{writing: make(chan struct{}), ended: make(chan struct{})}
	sender := newPacketSender().(*packetSender)
	defer sender.Close()
	go sender.Process(conn, nil)
	packet := &testPacket{metadata: C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 1}}
	sender.Send(packet)
	<-conn.writing
	sender.writing.Store(time.Now().Add(-unansweredAfterChange).UnixNano())
	sender.Send(packet)
	select {
	case <-conn.ended:
		t.Fatal("ended too early")
	case <-time.After(50 * time.Millisecond):
	}
	iface.NotifyChange()
	sender.Send(packet)
	select {
	case <-conn.ended:
	case <-time.After(time.Second):
		t.Fatal("not ended")
	}
}

func TestUnansweredAfterNetworkChange(t *testing.T) {
	// send returns how long after the change the session is renewed, 0 for not at all
	send := func(interval time.Duration, received func(at time.Duration) int64) time.Duration {
		var u unansweredPackets
		start := time.Now()
		change := start.Add(-time.Minute) // before the session, doesn't matter
		for at := time.Duration(0); at < 25*time.Second; at += interval {
			if at == 5*time.Second {
				change = start.Add(at)
			}
			if u.sentAfter(change, start.Add(at), received(at)) {
				return at - 5*time.Second
			}
			u.sent(start.Add(at), received(at))
		}
		return 0
	}
	require.Zero(t, send(time.Second, func(at time.Duration) int64 { return int64(at) }), "still works")
	require.Zero(t, send(time.Second, func(at time.Duration) int64 {
		if at >= 7*time.Second {
			return 2
		}
		return 1
	}), "answered in time")
	require.Equal(t, unansweredAfterChange, send(time.Second, func(at time.Duration) int64 {
		if at > 5*time.Second {
			at = 5 * time.Second
		}
		return int64(at)
	}), "path died")
}

// A PacketConn on a shared connection that can't send anymore takes long to close.
type slowClosePacketConn struct {
	C.PacketConn
	closing, closed chan struct{}
}

func (c *slowClosePacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	return nil, nil, nil, net.ErrClosed
}

func (c *slowClosePacketConn) Close() error {
	close(c.closing)
	<-c.closed
	return nil
}

func TestSlowCloseDoesNotKeepSession(t *testing.T) {
	const key = "TestSlowCloseDoesNotKeepSession"
	conn := &slowClosePacketConn{closing: make(chan struct{}), closed: make(chan struct{})}
	defer close(conn.closed)
	sender, loaded := natTable.GetOrCreate(key, newPacketSender)
	require.False(t, loaded)
	go handleUDPToLocal(nil, conn, sender, key, netip.AddrPort{})
	<-conn.closing
	next, loaded := natTable.GetOrCreate(key, newPacketSender)
	require.False(t, loaded, "the next packet has to start a new session")
	next.Close()
	natTable.Delete(key)
}

// A PacketConn with a fixed number of packets to read.
type countedPacketConn struct {
	C.PacketConn
	packets   int
	deadlines int
}

func (c *countedPacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	if c.packets == 0 {
		return nil, nil, nil, net.ErrClosed
	}
	c.packets--
	return []byte{0}, nil, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1}, nil
}

func (c *countedPacketConn) SetReadDeadline(time.Time) error {
	c.deadlines++
	return nil
}

func (c *countedPacketConn) Close() error { return nil }

type writeBackFunc func() error

func (f writeBackFunc) WriteBack([]byte, net.Addr) (int, error) { return 0, f() }

func TestWriteBackErrors(t *testing.T) {
	run := func(errs ...error) (written, deadlines int) {
		conn := &countedPacketConn{packets: len(errs)}
		handleUDPToLocal(writeBackFunc(func() error {
			written++
			return errs[written-1]
		}), conn, newPacketSender(), "TestWriteBackErrors", netip.AddrPort{})
		return written, conn.deadlines
	}
	down := &net.OpError{Op: "write", Net: "udp", Err: os.NewSyscallError("sendto", syscall.ENETUNREACH)}

	written, deadlines := run(nil, down, down, nil, nil)
	require.Equal(t, 5, written, "the session has to outlast a moment without the interface")
	require.Equal(t, 3, deadlines, "a client that stays away must not keep its session")

	written, _ = run(nil, net.ErrClosed, nil)
	require.Equal(t, 2, written, "the client is gone")
}

// Two names on one server have different fake IPs, and the same port may be used for both, one
// after the other.
func TestReplyOriginFollowsTheClient(t *testing.T) {
	s := newPacketSender().(*packetSender)
	target := netip.MustParseAddr("203.0.113.1")
	first, second := netip.MustParseAddr("198.18.0.4"), netip.MustParseAddr("198.18.0.5")
	add := func(origin netip.Addr) {
		s.AddMapping(&C.Metadata{DstIP: origin}, &C.Metadata{Host: "x.test", DstIP: target})
	}
	add(first)
	require.Equal(t, first, s.RestoreReadFrom(target))
	add(second)
	require.Equal(t, first, s.RestoreReadFrom(target), "the first one is still in use")

	now := time.Now()
	s.useOrigin(target, second, now.Add(originPause))
	require.Equal(t, second, s.RestoreReadFrom(target))
	s.useOrigin(target, first, now.Add(originPause+time.Second))
	require.Equal(t, second, s.RestoreReadFrom(target))

	other := netip.MustParseAddr("203.0.113.2")
	require.Equal(t, other, s.RestoreReadFrom(other))
}
