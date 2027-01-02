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

	"golang.org/x/exp/slices"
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

// lostSet tracks what this host had and doesn't have anymore.
type lostSet[K comparable] struct {
	present map[K]struct{}
	lost    map[K]time.Time
}

// update returns whether something got lost, and whether any is within its grace period.
func (l *lostSet[K]) update(present map[K]struct{}, now time.Time) (lost, pending bool) {
	if l.lost == nil {
		l.lost = make(map[K]time.Time)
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

func (l *lostSet[K]) gone(addr K, now time.Time) bool {
	since, ok := l.lost[addr]
	return ok && now.Sub(since) >= addressGrace
}

// age returns since how long that is lost which is so for the longest time.
func (l *lostSet[K]) age(now time.Time) (age time.Duration) {
	for _, since := range l.lost {
		if d := now.Sub(since); d > age {
			age = d
		}
	}
	return age
}

func (l *lostSet[K]) forget(now time.Time) {
	for addr, since := range l.lost {
		if now.Sub(since) >= 2*networkInterval {
			delete(l.lost, addr)
		}
	}
}

// lostAddrs are addresses of this host.
type lostAddrs struct{ lostSet[netip.Addr] }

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

// homeMemory is longer than the time without an address that a connection from it survives.
const homeMemory = time.Hour

// addrHomes tracks which interfaces the addresses of this host are on. A connection that is
// bound to an interface doesn't follow its address to another one, even with the same name.
type addrHomes map[netip.Addr]addrHome

type addrHome struct {
	on    []int // indexes of interfaces
	since time.Time
	seen  time.Time
}

// update returns whether an address moved to another interface.
func (h addrHomes) update(on map[netip.Addr][]int, now time.Time) (moved bool) {
	for addr, indexes := range on {
		home, known := h[addr]
		if known && !slices.ContainsFunc(home.on, func(i int) bool { return slices.Contains(indexes, i) }) {
			home.since = now
			moved = true
		}
		home.on, home.seen = indexes, now
		h[addr] = home
	}
	for addr, home := range h {
		if now.Sub(home.seen) >= homeMemory {
			delete(h, addr)
		}
	}
	return moved
}

// moved tells whether the address moved to another interface after start.
func (h addrHomes) moved(addr netip.Addr, start time.Time) bool {
	return start.Before(h[addr].since)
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
// The same goes for what is bound to an interface that was removed, as happens when a PPPoE
// connection is made again or a USB adapter plugged in, even if the address is the same. And
// for UDP sockets that are bound to an interface without an address: they have none to tell.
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

	host := hostNetwork{homes: make(addrHomes)}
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
		timer.Reset(m.checkNetwork(&host, notified))
		awake = time.Now() // it can take a while
	}
}

// hostNetwork is what checkNetwork remembers from one time to the next.
type hostNetwork struct {
	addrs lostAddrs
	links lostSet[iface.Link]
	homes addrHomes
}

func (m *Manager) checkNetwork(host *hostNetwork, notified bool) (next time.Duration) {
	local, err := iface.LookupLocal()
	if err != nil {
		return networkInterval
	}
	now := time.Now()
	lost, pending := host.addrs.update(local.Addrs, now)
	host.links.update(local.Links, now) // goes along with an address
	if moved := host.homes.update(local.On, now); (lost || moved) && !notified {
		iface.NotifyChange()
		resolver.ResetConnection()
	}

	// What is bound to a removed interface is dead for good, whatever comes back.
	binds := dialer.BindsInterface()
	m.closeLost(func(c Tracker, from netip.Addr) bool {
		detached, known := N.Detached(c)
		return detached || !known && binds && host.homes.moved(from, c.Info().Start)
	}, func(_ iface.Link, conn net.PacketConn) bool {
		detached, _ := N.Detached(conn)
		return detached
	})

	if age := host.addrs.age(now); age >= addressGrace {
		if !host.addrs.elsewhere(sourceAddrs()...) {
			if age < offlineGrace {
				return addressGrace
			}
			return networkInterval
		}
		m.closeLost(func(_ Tracker, from netip.Addr) bool {
			return host.addrs.gone(from, now)
		}, func(link iface.Link, _ net.PacketConn) bool {
			return host.links.gone(link, now)
		})
		host.addrs.forget(now)
		host.links.forget(now)
	}
	if pending {
		return addressGrace
	}
	return networkInterval
}

// closeLost closes the connections, by the address they leave from, and the sockets of shared
// ones without such an address that are lost.
func (m *Manager) closeLost(conn func(c Tracker, from netip.Addr) bool, socket func(link iface.Link, conn net.PacketConn) bool) {
	sockets, conns := iface.CloseSockets(socket), 0
	m.Range(func(c Tracker) bool {
		var from netip.AddrPort
		if c, ok := c.(interface{ LocalAddr() net.Addr }); ok {
			from = localAddrPort(c.LocalAddr())
		}
		if conn(c, from.Addr()) && !mptcp.HasOtherPath(from) {
			conns++
			go c.Abort() // may block on writing to the dead connection
		}
		return true
	})
	if sockets > 0 || conns > 0 {
		log.Infoln("[Network] closed %d connections and %d shared sockets from an address or interface this host lost", conns, sockets)
	}
}
