//go:build linux && !android

package sing_tun

import (
	"testing"

	"github.com/mdlayher/netlink"
	"github.com/mdlayher/netlink/nlenc"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func testRule(family byte, priority, flags uint32) rule {
	attributes, _ := netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.FRA_TABLE, Data: nlenc.Uint32Bytes(2022)},
		{Type: unix.FRA_PRIORITY, Data: nlenc.Uint32Bytes(priority)},
	})
	header := make([]byte, ruleHeaderLen)
	header[0] = family
	nlenc.PutUint32(header[8:], flags)
	return append(header, attributes...)
}

func TestRuleKeeper(t *testing.T) {
	first4 := testRule(unix.AF_INET, 9000, unix.FIB_RULE_INVERT|unix.FIB_RULE_UNRESOLVED)
	second4 := testRule(unix.AF_INET, 9001, 0)
	first6 := testRule(unix.AF_INET6, 9000, 0)
	require.Equal(t, 9001, second4.priority())
	saved := []rule{first4, second4, first6}
	require.Empty(t, missing(saved, saved))
	require.Equal(t, saved, missing(saved, nil), "all in the order of before")
	require.Equal(t, []rule{first6}, missing(saved, []rule{first4, second4}))
	require.Empty(t, missing(saved, []rule{second4, first6}), "only part of them")

	data := first4.message().Data
	require.EqualValues(t, unix.FIB_RULE_INVERT, nlenc.Uint32(data[8:12]))
	require.Equal(t, []byte(first4[ruleHeaderLen:]), data[ruleHeaderLen:])
	require.EqualValues(t, unix.FIB_RULE_INVERT|unix.FIB_RULE_UNRESOLVED, nlenc.Uint32(first4[8:12]))
}
