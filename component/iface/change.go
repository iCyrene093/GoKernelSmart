package iface

import (
	"net"
	"net/netip"
	"sync/atomic"
	"time"
)

var (
	lastChange     atomic.Pointer[time.Time]
	lastWake       atomic.Pointer[time.Time]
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

// NotifyWake is called after this host slept for a while.
func NotifyWake() {
	now := time.Now()
	lastWake.Store(&now)
}

// LastNetworkChange returns when NotifyChange was called last, or the zero time.
func LastNetworkChange() time.Time { return load(&lastChange) }

// LastChange returns since when connections may be dead without a sign of it, or the zero
// time: the network may have changed, or this host slept, which servers and NATs take for a
// connection that is gone. Our timers stand still meanwhile.
func LastChange() time.Time {
	change, wake := load(&lastChange), load(&lastWake)
	if wake.After(change) {
		return wake
	}
	return change
}

func load(p *atomic.Pointer[time.Time]) time.Time {
	if at := p.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

// SetChangeListener sets what NotifyChange calls, it must not block.
func SetChangeListener(listener func()) {
	changeListener.Store(&listener)
}

// Local is what this host can send from.
type Local struct {
	Addrs map[netip.Addr]struct{}
	Links map[Link]struct{}
	On    map[netip.Addr][]int // the indexes of the interfaces with an address
}

// LookupLocal looks up the unicast addresses of all interfaces that are up.
func LookupLocal() (*Local, error) {
	FlushCache()
	ifaces, err := Interfaces()
	if err != nil {
		return nil, err
	}
	local := &Local{
		Addrs: make(map[netip.Addr]struct{}),
		Links: make(map[Link]struct{}),
		On:    make(map[netip.Addr][]int),
	}
	for _, i := range ifaces {
		if i.Flags&net.FlagUp == 0 {
			continue
		}
		for _, prefix := range i.Addresses {
			if addr := prefix.Addr().Unmap(); addr.IsGlobalUnicast() {
				local.Addrs[addr] = struct{}{}
				local.Links[Link{Name: i.Name, Is4: addr.Is4()}] = struct{}{}
				local.On[addr] = append(local.On[addr], i.Index)
			}
		}
	}
	return local, nil
}
