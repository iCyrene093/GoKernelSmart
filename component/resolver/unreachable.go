package resolver

import (
	"net/netip"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/randv2"
)

const (
	unreachableTime  = 2 * time.Minute
	unreachableLimit = 1024
)

// unreachableAddrs remembers the addresses that didn't answer lately.
//
// It only changes which address of a host is tried first. None is left out, as the
// network here may have been the cause, or the address may work by now.
type unreachableAddrs struct {
	mu    sync.Mutex
	since map[netip.Addr]time.Time
	count atomic.Int32 // len(since), most of the time there are none
}

var unreachable unreachableAddrs

// NoteAnswer tells whether a server at the address answered.
func NoteAnswer(ip netip.Addr, answers bool) {
	unreachable.note(ip.Unmap(), answers, time.Now())
}

// ResetUnreachable is for a change of the network.
func ResetUnreachable() {
	unreachable.mu.Lock()
	defer unreachable.mu.Unlock()
	unreachable.since = nil
	unreachable.count.Store(0)
}

// PreferReachable returns the addresses with those at the end that didn't answer lately,
// the ones where that is longest ago first. It doesn't change ips.
func PreferReachable(ips []netip.Addr) []netip.Addr {
	return unreachable.sort(ips, time.Now())
}

// pickIP returns a random one of the addresses, if possible one that isn't known to be
// unreachable.
func pickIP(ips []netip.Addr) netip.Addr {
	return unreachable.pick(ips, time.Now())
}

func (u *unreachableAddrs) note(ip netip.Addr, answers bool, now time.Time) {
	if !ip.IsValid() || answers && u.count.Load() == 0 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if answers {
		delete(u.since, ip)
	} else {
		if u.since == nil {
			u.since = make(map[netip.Addr]time.Time)
		}
		if _, ok := u.since[ip]; !ok && len(u.since) >= unreachableLimit {
			u.shrink(now)
		}
		u.since[ip] = now
	}
	u.count.Store(int32(len(u.since)))
}

// shrink must be called with u.mu held.
func (u *unreachableAddrs) shrink(now time.Time) {
	for ip, since := range u.since {
		if now.Sub(since) >= unreachableTime {
			delete(u.since, ip)
		}
	}
	for ip := range u.since {
		if len(u.since) < unreachableLimit {
			return
		}
		delete(u.since, ip)
	}
}

func (u *unreachableAddrs) sort(ips []netip.Addr, now time.Time) []netip.Addr {
	sorted, _ := u.split(ips, now)
	return sorted
}

func (u *unreachableAddrs) pick(ips []netip.Addr, now time.Time) netip.Addr {
	sorted, reachable := u.split(ips, now)
	if reachable == 0 {
		return sorted[0]
	}
	return sorted[randv2.IntN(reachable)]
}

// split is sort, and also returns how many addresses are not known to be unreachable.
func (u *unreachableAddrs) split(ips []netip.Addr, now time.Time) ([]netip.Addr, int) {
	if len(ips) < 2 || u.count.Load() == 0 {
		return ips, len(ips)
	}
	type silentAddr struct {
		ip    netip.Addr
		since time.Time
	}
	var silent []silentAddr
	sorted := make([]netip.Addr, 0, len(ips))
	u.mu.Lock()
	for _, ip := range ips {
		if since, ok := u.since[ip.Unmap()]; ok && now.Sub(since) < unreachableTime {
			silent = append(silent, silentAddr{ip, since})
		} else {
			sorted = append(sorted, ip)
		}
	}
	u.mu.Unlock()
	if len(silent) == 0 {
		return ips, len(ips)
	}
	sort.SliceStable(silent, func(i, j int) bool { return silent[i].since.Before(silent[j].since) })
	reachable := len(sorted)
	for _, addr := range silent {
		sorted = append(sorted, addr.ip)
	}
	return sorted, reachable
}
