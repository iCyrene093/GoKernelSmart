package iface

import (
	"net"
	"net/netip"
	"sync/atomic"
	"time"
)

var (
	lastChange     atomic.Pointer[time.Time]
	changeListener atomic.Pointer[func()]
)

// NotifyChange is called when the network that connections leave by may have changed.
func NotifyChange() {
	now := time.Now()
	lastChange.Store(&now)
	if listener := changeListener.Load(); listener != nil {
		(*listener)()
	}
}

// LastChange returns when NotifyChange was called last, or the zero time.
func LastChange() time.Time {
	if at := lastChange.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

// SetChangeListener sets what NotifyChange calls, it must not block.
func SetChangeListener(listener func()) {
	changeListener.Store(&listener)
}

// LocalAddrs looks up the unicast addresses of all interfaces that are up.
func LocalAddrs() (map[netip.Addr]struct{}, error) {
	FlushCache()
	ifaces, err := Interfaces()
	if err != nil {
		return nil, err
	}
	addrs := make(map[netip.Addr]struct{})
	for _, i := range ifaces {
		if i.Flags&net.FlagUp == 0 {
			continue
		}
		for _, prefix := range i.Addresses {
			if addr := prefix.Addr().Unmap(); addr.IsGlobalUnicast() {
				addrs[addr] = struct{}{}
			}
		}
	}
	return addrs, nil
}
