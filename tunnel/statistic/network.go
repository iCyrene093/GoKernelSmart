package statistic

import (
	"net"
	"net/netip"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/log"
)

const (
	// networkInterval is how often the addresses of this host are looked up without
	// being told of a change, which only happens with TUN.
	networkInterval = 10 * time.Second
	// addressGrace is for an address that comes back soon, its connections survive that.
	addressGrace = 3 * time.Second
)

// lostAddrs tracks addresses that this host had and doesn't have anymore.
type lostAddrs struct {
	present map[netip.Addr]struct{}
	lost    map[netip.Addr]time.Time
}

// update returns whether an address got lost, and whether one is within its grace period.
func (l *lostAddrs) update(present map[netip.Addr]struct{}, now time.Time) (lost, pending bool) {
	if l.lost == nil {
		l.lost = make(map[netip.Addr]time.Time)
	}
	for addr := range l.present {
		if _, ok := present[addr]; !ok {
			l.lost[addr] = now
			lost = true
		}
	}
	l.present = present
	for addr, since := range l.lost {
		if _, ok := present[addr]; ok {
			delete(l.lost, addr)
		} else if now.Sub(since) < addressGrace {
			pending = true
		}
	}
	return
}

func (l *lostAddrs) gone(addr netip.Addr, now time.Time) bool {
	since, ok := l.lost[addr]
	return ok && now.Sub(since) >= addressGrace
}

func (l *lostAddrs) forget(now time.Time) {
	for addr, since := range l.lost {
		if now.Sub(since) >= 2*networkInterval {
			delete(l.lost, addr)
		}
	}
}

func localAddr(addr net.Addr) netip.Addr {
	// Packet outbounds wrap the socket address to give each session a unique ID.
	for depth := 0; depth < 16; depth++ {
		wrapped, ok := addr.(N.CustomAddr)
		if !ok {
			break
		}
		addr = wrapped.RawAddr()
	}
	var ip net.IP
	switch addr := addr.(type) {
	case *net.TCPAddr:
		if addr != nil {
			ip = addr.IP
		}
	case *net.UDPAddr:
		if addr != nil {
			ip = addr.IP
		}
	}
	local, _ := netip.AddrFromSlice(ip)
	return local.Unmap()
}

// watchNetwork closes connections from an address that this host lost. No packet can reach
// them anymore, but TCP only notices after many minutes when it sends, and never when it
// waits. An application that connects through us doesn't see that the network changed, so
// it would wait as well.
func (m *Manager) watchNetwork() {
	changed := make(chan struct{}, 1)
	iface.SetChangeListener(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})

	var addrs lostAddrs
	timer := time.NewTimer(time.Second) // know the addresses before they change
	defer timer.Stop()
	for {
		notified := false
		select {
		case <-timer.C:
		case <-changed:
			notified = true
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		timer.Reset(m.checkNetwork(&addrs, notified))
	}
}

func (m *Manager) checkNetwork(addrs *lostAddrs, notified bool) (next time.Duration) {
	present, err := iface.LocalAddrs()
	if err != nil {
		return networkInterval
	}
	now := time.Now()
	lost, pending := addrs.update(present, now)
	if lost && !notified {
		iface.NotifyChange()
		resolver.ResetConnection()
	}
	if len(addrs.lost) > 0 {
		count := 0
		m.Range(func(c Tracker) bool {
			if conn, ok := c.(interface{ LocalAddr() net.Addr }); ok && addrs.gone(localAddr(conn.LocalAddr()), now) {
				count++
				go c.Close() // may block on writing to the dead connection
			}
			return true
		})
		if count > 0 {
			log.Infoln("[Network] closed %d connections from an address this host lost", count)
		}
		addrs.forget(now)
	}
	if pending {
		return addressGrace
	}
	return networkInterval
}
