//go:build linux && !android

package sing_tun

import (
	"net/netip"
	"testing"

	"github.com/metacubex/nftables"
	"github.com/stretchr/testify/require"
)

func TestSetElements(t *testing.T) {
	key := func(s string) []byte { return netip.MustParseAddr(s).AsSlice() }
	addresses := []netip.Prefix{
		netip.MustParsePrefix("192.168.0.0/24"),
		netip.MustParsePrefix("192.168.1.0/24"),
		netip.MustParsePrefix("255.255.255.0/24"),
		netip.MustParsePrefix("2001:db8::/64"),
	}
	elements, err := setElements(addresses, true)
	require.NoError(t, err)
	require.Equal(t, []nftables.SetElement{
		{Key: key("192.168.0.0")}, {Key: key("192.168.2.0"), IntervalEnd: true},
		{Key: key("255.255.255.0")}, // up to the last address
	}, elements)
	elements, err = setElements(addresses, false)
	require.NoError(t, err)
	require.Equal(t, []nftables.SetElement{
		{Key: key("2001:db8::")}, {Key: key("2001:db8:0:1::"), IntervalEnd: true},
	}, elements)
}
