//go:build linux && !android

package sing_tun

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/log"

	tun "github.com/metacubex/sing-tun"
	"github.com/metacubex/sing/common/control"
	"github.com/metacubex/sing/common/logger"
	"github.com/metacubex/sing/common/x/list"
	"github.com/sagernet/netlink"
	"golang.org/x/sys/unix"
)

// checkDelay lets a change of several steps finish. The updates come one per second.
const checkDelay = 500 * time.Millisecond

// routeMonitor is a tun.DefaultInterfaceMonitor that also knows a default route with
// several next hops. The one of the library fails with such a route, and never found an
// interface when it was there from the start: then nothing but the local network could be
// reached. Nor do further updates postpone its search.
type routeMonitor struct {
	network          tun.NetworkUpdateMonitor
	finder           control.InterfaceFinder
	defaultInterface atomic.Pointer[control.Interface]

	checkAccess sync.Mutex
	checked     bool // guarded by checkAccess

	access    sync.Mutex
	element   *list.Element[tun.NetworkUpdateCallback]
	callbacks list.List[tun.DefaultInterfaceUpdateCallback]
	timer     *time.Timer // of the next check
	closed    bool
}

func newDefaultInterfaceMonitor(network tun.NetworkUpdateMonitor, _ logger.Logger, options tun.DefaultInterfaceMonitorOptions) (tun.DefaultInterfaceMonitor, error) {
	return &routeMonitor{network: network, finder: options.InterfaceFinder}, nil
}

func (m *routeMonitor) Start() error {
	element := m.network.RegisterCallback(m.checkLater)
	m.access.Lock()
	m.element = element
	m.access.Unlock()
	m.check()
	return nil
}

func (m *routeMonitor) Close() error {
	m.access.Lock()
	element := m.element
	m.element = nil
	m.closed = true
	if m.timer != nil {
		m.timer.Stop()
	}
	m.access.Unlock()
	if element != nil {
		m.network.UnregisterCallback(element)
	}
	return nil
}

func (m *routeMonitor) checkLater() {
	m.access.Lock()
	defer m.access.Unlock()
	if m.timer != nil || m.closed {
		return
	}
	m.timer = time.AfterFunc(checkDelay, func() {
		m.access.Lock()
		m.timer = nil
		closed := m.closed
		m.access.Unlock()
		if !closed {
			m.check()
		}
	})
}

func (m *routeMonitor) check() {
	m.checkAccess.Lock()
	defer m.checkAccess.Unlock()
	next, err := m.find()
	if err != nil {
		log.Errorln("[TUN] check interface: %s", err)
		m.checkLater()
		return
	}
	last := m.defaultInterface.Swap(next)
	checked := m.checked
	m.checked = true
	if checked && (next == nil && last == nil || next != nil && last != nil && last.Equals(*next)) {
		return
	}
	m.access.Lock()
	callbacks := m.callbacks.Array()
	m.access.Unlock()
	for _, callback := range callbacks {
		callback(next, 0)
	}
}

// find returns nil without an error when there is no default route.
func (m *routeMonitor) find() (*control.Interface, error) {
	err := m.finder.Update()
	if err != nil {
		return nil, err
	}
	routes, err := netlink.RouteListFiltered(netlink.FAMILY_ALL, &netlink.Route{Table: unix.RT_TABLE_MAIN}, netlink.RT_FILTER_TABLE)
	if err != nil {
		return nil, err
	}
	for _, index := range defaultLinks(routes) {
		var found *control.Interface
		found, err = m.finder.ByIndex(index)
		if err == nil {
			return found, nil
		}
	}
	return nil, err
}

// defaultLinks returns the interfaces of the default routes in the order of the system,
// those without a link last.
func defaultLinks(routes []netlink.Route) (links []int) {
	var dead []int
	for _, route := range routes {
		if route.Dst != nil || route.Type != unix.RTN_UNICAST {
			continue
		}
		hops := route.MultiPath
		if len(hops) == 0 {
			hops = []*netlink.NexthopInfo{{LinkIndex: route.LinkIndex, Flags: route.Flags}}
		}
		for _, hop := range hops {
			if hop.Flags&(unix.RTNH_F_DEAD|unix.RTNH_F_LINKDOWN) != 0 {
				dead = append(dead, hop.LinkIndex)
			} else {
				links = append(links, hop.LinkIndex)
			}
		}
	}
	return append(links, dead...)
}

func (m *routeMonitor) DefaultInterface() *control.Interface {
	return m.defaultInterface.Load()
}

func (m *routeMonitor) OverrideAndroidVPN() bool { return false }

func (m *routeMonitor) AndroidVPNEnabled() bool { return false }

func (m *routeMonitor) RegisterCallback(callback tun.DefaultInterfaceUpdateCallback) *list.Element[tun.DefaultInterfaceUpdateCallback] {
	m.access.Lock()
	defer m.access.Unlock()
	return m.callbacks.PushBack(callback)
}

func (m *routeMonitor) UnregisterCallback(element *list.Element[tun.DefaultInterfaceUpdateCallback]) {
	m.access.Lock()
	defer m.access.Unlock()
	m.callbacks.Remove(element)
}
