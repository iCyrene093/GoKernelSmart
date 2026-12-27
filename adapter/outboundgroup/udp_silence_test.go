package outboundgroup

import (
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type countingPacketConn struct {
	C.PacketConn
	closed atomic.Bool
}

func (c *countingPacketConn) WriteTo(b []byte, _ net.Addr) (int, error) { return len(b), nil }
func (c *countingPacketConn) ReadFrom(b []byte) (int, net.Addr, error)  { return len(b), nil, nil }
func (c *countingPacketConn) Close() error                              { c.closed.Store(true); return nil }

func TestSilentPacketConn(t *testing.T) {
	newConn := func(dead bool) (*silentPacketConn, *countingPacketConn, chan struct{}) {
		pc, tested := &countingPacketConn{}, make(chan struct{}, 100)
		c := newSilentPacketConn(pc, func() bool { tested <- struct{}{}; return dead }).(*silentPacketConn)
		return c, pc, tested
	}
	settle := func() { time.Sleep(50 * time.Millisecond) }
	now := time.Now()

	c, pc, tested := newConn(true)
	c.sent(now)
	c.sent(now.Add(udpSilence - time.Second))
	settle()
	require.Empty(t, tested)
	c.sent(now.Add(udpSilence))
	settle()
	require.Len(t, tested, 1)
	require.True(t, pc.closed.Load(), "a session over a dead proxy ends")

	c, pc, tested = newConn(false)
	c.sent(now)
	c.sent(now.Add(udpSilence))
	settle()
	require.Len(t, tested, 1)
	require.False(t, pc.closed.Load(), "the proxy works")

	c, _, tested = newConn(true)
	for i := 0; i < 100; i++ { // answered
		c.sent(now.Add(time.Duration(i) * time.Second))
		_, _, _ = c.ReadFrom(nil)
	}
	for i := 0; i < 10; i++ { // keepalives
		c.sent(now.Add(time.Duration(200+i*15) * time.Second))
	}
	settle()
	require.Empty(t, tested)

	c, _, tested = newConn(true)
	c.sent(now.Add(-udpSilenceMin))
	_ = c.Close()
	settle()
	require.Len(t, tested, 1, "the client gave up")

	var tests udpSilenceTests
	require.True(t, tests.allow("a", now))
	require.True(t, tests.allow("b", now))
	require.False(t, tests.allow("a", now.Add(udpSilenceTestInterval-1)))
	require.True(t, tests.allow("a", now.Add(udpSilenceTestInterval)))

	// nothing in the group passes, the test URL may be unreachable
	allowedAfter := func(d time.Duration) bool {
		tests.last = map[string]time.Time{"a": now}
		return tests.allow("a", now.Add(d))
	}
	for _, interval := range []time.Duration{2 * udpSilenceTestInterval, udpSilenceTestMax, udpSilenceTestMax} {
		tests.tested(false)
		require.False(t, allowedAfter(interval-1))
		require.True(t, allowedAfter(interval))
	}
	tests.tested(true)
	require.True(t, allowedAfter(udpSilenceTestInterval))
}
