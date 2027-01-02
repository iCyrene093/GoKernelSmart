package statistic

import (
	"context"
	"net"
	"net/netip"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/mptcp"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/log"
)

const (
	// networkInterval is how often the addresses of this host are looked up without
	// being told of a change, which only happens with TUN.
	networkInterval = 10 * time.Second
	// addressGrace is for an address that comes back soon, its connections survive that.
	addressGrace = 3 * time.Second
	// offlineGrace is how long addressGrace stays the interval while there is no network.
	offlineGrace = time.Minute
	// sleepInterval is how often it is checked that this host didn't sleep.
	sleepInterval = time.Second
	// minSleep is less than what servers forget silent connections after.
	minSleep = 15 * time.Second
)

// slept tells whether this host slept or this process was suspended between two times that
// are not far from each other. The monotonic clock only advances during the latter.
func slept(last, now time.Time) bool {
	return now.Sub(last) >= minSleep || now.Round(0).Sub(last.Round(0)) >= minSleep
}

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

// age returns since how long the address is lost that is so for the longest time.
func (l *lostAddrs) age(now time.Time) (age time.Duration) {
	for _, since := range l.lost {
		if d := now.Sub(since); d > age {
			age = d
		}
	}
	return age
}

func (l *lostAddrs) forget(now time.Time) {
	for addr, since := range l.lost {
		if now.Sub(since) >= 2*networkInterval {
			delete(l.lost, addr)
		}
	}
}

// elsewhere tells whether this host can send from an address that it didn't lose. locals
// are the addresses it would send from, invalid ones without a route.
func (l *lostAddrs) elsewhere(locals ...netip.Addr) bool {
	for _, local := range locals {
		if _, lost := l.lost[local]; local.IsValid() && !lost {
			return true
		}
	}
	return false
}

// sourceAddrs returns the addresses that new connections leave by. Connecting a UDP socket
// looks up the route without sending anything.
func sourceAddrs() []netip.Addr {
	var addrs []netip.Addr
	for network, address := range map[string]string{"udp4": "1.1.1.1:443", "udp6": "[2606:4700:4700::1111]:443"} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		conn, err := dialer.DialContext(ctx, network, address)
		cancel()
		if err == nil {
			addrs = append(addrs, localAddr(conn.LocalAddr()))
			_ = conn.Close()
		}
	}
	return addrs
}

func localAddr(addr net.Addr) netip.Addr {
	return localAddrPort(addr).Addr()
}

func localAddrPort(addr net.Addr) netip.AddrPort {
	// Packet outbounds wrap the socket address to give each session a unique ID.
	for depth := 0; depth < 16; depth++ {
		wrapped, ok := addr.(N.CustomAddr)
		if !ok {
			break
		}
		addr = wrapped.RawAddr()
	}
	var ip net.IP
	var port int
	switch addr := addr.(type) {
	case *net.TCPAddr:
		if addr != nil {
			ip, port = addr.IP, addr.Port
		}
	case *net.UDPAddr:
		if addr != nil {
			ip, port = addr.IP, addr.Port
		}
	}
	local, _ := netip.AddrFromSlice(ip)
	return netip.AddrPortFrom(local.Unmap(), uint16(port))
}

// watchNetwork closes connections from an address that this host lost. No packet can reach
// them anymore, but TCP only notices after many minutes when it sends, and never when it
// waits. An application that connects through us doesn't see that the network changed, so
// it would wait as well.
//
// Without another way out, closing them gains nothing: they go on if the same address comes
// back, as it often does when a Wi-Fi or a dial-up connection is made again.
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
	ticker := time.NewTicker(sleepInterval)
	defer ticker.Stop()
	awake := time.Now()
	for {
		notified := false
		select {
		case <-timer.C:
		case <-changed:
			notified = true
		case <-ticker.C:
			now := time.Now()
			if !slept(awake, now) {
				awake = now
				continue
			}
			log.Infoln("[Network] this host slept, new connections don't share old ones")
			iface.NotifyWake()
			resolver.ResetConnection()
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(m.checkNetwork(&addrs, notified))
		awake = time.Now() // it can take a while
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
	if age := addrs.age(now); age >= addressGrace {
		if !addrs.elsewhere(sourceAddrs()...) {
			if age < offlineGrace {
				return addressGrace
			}
			return networkInterval
		}
		count := 0
		m.Range(func(c Tracker) bool {
			conn, ok := c.(interface{ LocalAddr() net.Addr })
			if !ok {
				return true
			}
			local := localAddrPort(conn.LocalAddr())
			if addrs.gone(local.Addr(), now) && !mptcp.HasOtherPath(local) {
				count++
				go c.Abort() // may block on writing to the dead connection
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
