package iface

import (
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWaitChange(t *testing.T) {
	set := func(addrs ...string) map[netip.Addr]struct{} {
		m := make(map[netip.Addr]struct{})
		for _, addr := range addrs {
			m[netip.MustParseAddr(addr)] = struct{}{}
		}
		return m
	}
	lookups := func(results ...map[netip.Addr]struct{}) func() map[netip.Addr]struct{} {
		return func() (m map[netip.Addr]struct{}) {
			m = results[0]
			if len(results) > 1 {
				results = results[1:]
			}
			return
		}
	}
	wait := func(results ...map[netip.Addr]struct{}) bool {
		return waitChange(50*time.Millisecond, 5*time.Millisecond, lookups(results...))
	}
	require.False(t, wait(set("10.0.0.1"), set("10.0.0.1")))
	require.False(t, wait(set("10.0.0.1"), nil, set("10.0.0.1")), "a failed lookup tells nothing")
	require.False(t, wait(nil, nil))
	require.True(t, wait(set("10.0.0.1"), set("10.0.0.1"), set("10.0.0.1", "10.0.0.2")))
	require.True(t, wait(set("10.0.0.1"), set("10.0.0.2")))
	require.True(t, wait(set(), set("10.0.0.2")))
	require.True(t, wait(nil, set(), set("10.0.0.2")))
	require.False(t, waitChange(0, time.Second, lookups(set(), set("10.0.0.2"))))
}
