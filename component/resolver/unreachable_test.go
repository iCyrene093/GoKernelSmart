package resolver

import (
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestUnreachable(t *testing.T) {
	a, b, c := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("192.0.2.3")
	ips := []netip.Addr{a, b, c}
	now := time.Now()
	var u unreachableAddrs
	assert.Equal(t, ips, u.sort(ips, now))

	u.note(a, false, now)
	u.note(c, false, now.Add(-time.Second))
	assert.Equal(t, []netip.Addr{b, c, a}, u.sort(ips, now))
	assert.Equal(t, []netip.Addr{a, b, c}, ips)
	for i := 0; i < 50; i++ {
		assert.Equal(t, b, u.pick(ips, now))
	}
	u.note(b, false, now)
	assert.Equal(t, c, u.pick(ips, now), "the one that failed first is next")
	assert.Equal(t, a, u.pick([]netip.Addr{a}, now))

	u.note(a, true, now)
	assert.Equal(t, a, u.pick(ips, now))
	assert.Equal(t, ips, u.sort(ips, now.Add(unreachableTime)))

	for i := 0; i < 2*unreachableLimit; i++ {
		u.note(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), false, now)
	}
	assert.LessOrEqual(t, len(u.since), unreachableLimit)
	u.note(netip.Addr{}, false, now)
}
