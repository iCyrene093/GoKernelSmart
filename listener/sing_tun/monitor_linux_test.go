//go:build linux && !android

package sing_tun

import (
	"net"
	"testing"

	"github.com/sagernet/netlink"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDefaultLinks(t *testing.T) {
	_, lan, _ := net.ParseCIDR("10.0.0.0/8")
	route := func(link, flags int) netlink.Route {
		return netlink.Route{Type: unix.RTN_UNICAST, LinkIndex: link, Flags: flags}
	}
	hops := netlink.Route{Type: unix.RTN_UNICAST, MultiPath: []*netlink.NexthopInfo{
		{LinkIndex: 5, Flags: unix.RTNH_F_DEAD | unix.RTNH_F_LINKDOWN}, {LinkIndex: 6}, {LinkIndex: 7},
	}}
	require.Empty(t, defaultLinks([]netlink.Route{
		{Type: unix.RTN_UNICAST, LinkIndex: 2, Dst: lan},
		{Type: unix.RTN_BLACKHOLE},
		{Type: unix.RTN_UNREACHABLE, LinkIndex: 1},
	}))
	require.Equal(t, []int{2, 3}, defaultLinks([]netlink.Route{route(2, 0), route(3, 0)}))
	require.Equal(t, []int{3, 2}, defaultLinks([]netlink.Route{route(2, unix.RTNH_F_LINKDOWN), route(3, unix.RTNH_F_ONLINK)}))
	require.Equal(t, []int{2}, defaultLinks([]netlink.Route{route(2, unix.RTNH_F_LINKDOWN)}))
	require.Equal(t, []int{6, 7, 8, 5}, defaultLinks([]netlink.Route{hops, route(8, 0)}))
}
