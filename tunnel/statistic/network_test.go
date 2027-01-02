package statistic

import (
	"net"
	"net/netip"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"

	"github.com/stretchr/testify/require"
)

func TestLostAddrs(t *testing.T) {
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	set := func(addrs ...netip.Addr) map[netip.Addr]struct{} {
		m := make(map[netip.Addr]struct{})
		for _, addr := range addrs {
			m[addr] = struct{}{}
		}
		return m
	}
	var l lostAddrs
	now := time.Now()
	lost, pending := l.update(set(a, b), now)
	require.False(t, lost || pending)

	lost, pending = l.update(set(b), now)
	require.True(t, lost && pending)
	require.False(t, l.gone(a, now), "within the grace period")

	// comes back in time
	lost, pending = l.update(set(a, b), now.Add(time.Second))
	require.False(t, lost || pending)
	require.False(t, l.gone(a, now.Add(time.Hour)))

	l.update(set(b), now)
	now = now.Add(addressGrace)
	lost, pending = l.update(set(b), now)
	require.False(t, lost || pending)
	require.True(t, l.gone(a, now))
	require.False(t, l.gone(b, now))
	require.False(t, l.gone(netip.Addr{}, now), "unknown address")
	require.False(t, l.gone(netip.MustParseAddr("10.0.0.1"), now), "address of a tunnel, never one of this host")
	l.forget(now.Add(time.Minute))
	require.False(t, l.gone(a, now))
}

func TestLostAddrsElsewhere(t *testing.T) {
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	var l lostAddrs
	now := time.Now()
	l.update(map[netip.Addr]struct{}{a: {}}, now)
	require.Zero(t, l.age(now))
	l.update(nil, now)
	require.Equal(t, time.Minute, l.age(now.Add(time.Minute)))
	require.False(t, l.elsewhere(), "no route, the address may come back")
	require.False(t, l.elsewhere(netip.Addr{}), "no route, the address may come back")
	require.False(t, l.elsewhere(a), "it came back just now")
	require.True(t, l.elsewhere(a, b))
}

func TestAddrHomes(t *testing.T) {
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	h := make(addrHomes)
	start := time.Now()
	require.False(t, h.update(map[netip.Addr][]int{a: {1}, b: {2, 3}}, start))
	require.False(t, h.moved(a, start.Add(-time.Hour)), "nothing is known about before")

	now := start.Add(time.Second)
	require.False(t, h.update(map[netip.Addr][]int{b: {3}}, now), "b is still on one of them")
	require.False(t, h.moved(b, start))

	now = now.Add(time.Second)
	require.True(t, h.update(map[netip.Addr][]int{a: {4}, b: {3}}, now))
	require.True(t, h.moved(a, start))
	require.False(t, h.moved(a, now), "made on the new interface")
	require.False(t, h.moved(b, start))
	require.False(t, h.moved(netip.Addr{}, start))
	require.False(t, h.update(map[netip.Addr][]int{a: {4}}, now.Add(homeMemory)))
	require.Len(t, h, 1)
}

func TestLocalAddr(t *testing.T) {
	require.Equal(t, "192.0.2.1", localAddr(&net.TCPAddr{IP: net.ParseIP("192.0.2.1")}).String())
	require.False(t, localAddr(nil).IsValid())
	require.False(t, localAddr((*net.TCPAddr)(nil)).IsValid())
	require.False(t, localAddr(&net.UnixAddr{}).IsValid())
}

func TestLocalAddrWrappedPacketConn(t *testing.T) {
	raw := &net.UDPAddr{IP: net.ParseIP("192.0.2.1")}
	wrapped := N.NewCustomAddr("proxy", "id", raw)
	require.Equal(t, netip.MustParseAddr("192.0.2.1"), localAddr(wrapped))
	require.Equal(t, localAddr(raw), localAddr(N.NewCustomAddr("outer", "id", wrapped)))
	require.False(t, localAddr(N.NewCustomAddr("proxy", "id", nil)).IsValid())
}

func TestSlept(t *testing.T) {
	last := time.Now()
	require.False(t, slept(last, last.Add(time.Second)))
	require.True(t, slept(last, last.Add(time.Minute)))
	require.True(t, slept(last, last.Round(0).Add(time.Minute)), "the monotonic clock stood still")
	require.False(t, slept(last, last.Round(0).Add(-time.Hour)), "the wall clock was set back")
}
