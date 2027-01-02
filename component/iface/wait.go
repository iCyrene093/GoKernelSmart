package iface

import (
	"net/netip"
	"time"
)

const addrInterval = 2 * time.Second

// WaitChange waits for delay, or until soon after the addresses of this host changed. It is for
// what failed without the right address and waits longer with each attempt.
func WaitChange(delay time.Duration) (changed bool) {
	return waitChange(delay, addrInterval, localAddrs)
}

// AfterChange calls f when WaitChange returns.
func AfterChange(delay time.Duration, f func(changed bool)) {
	go func() { f(WaitChange(delay)) }()
}

func localAddrs() map[netip.Addr]struct{} {
	local, err := LookupLocal()
	if err != nil {
		return nil
	}
	return local.Addrs
}

func waitChange(delay, interval time.Duration, lookup func() map[netip.Addr]struct{}) (changed bool) {
	before := lookup()
	for start := time.Now(); ; {
		left := delay - time.Since(start)
		if left <= 0 {
			return false
		}
		if left > interval {
			left = interval
		}
		time.Sleep(left)
		if now := lookup(); before == nil {
			before = now
		} else if now != nil && !sameAddrs(before, now) {
			return true
		}
	}
}

func sameAddrs(a, b map[netip.Addr]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for addr := range a {
		if _, ok := b[addr]; !ok {
			return false
		}
	}
	return true
}
