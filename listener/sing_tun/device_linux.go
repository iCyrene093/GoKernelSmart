//go:build linux && !android

package sing_tun

import (
	"errors"
	"net"
	"os"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"

	mdnetlink "github.com/mdlayher/netlink"
	"github.com/metacubex/nftables"
	tun "github.com/metacubex/sing-tun"
	"github.com/sagernet/netlink"
	"golang.org/x/sys/unix"
)

// downGrace is for a device that is set down and up again.
const downGrace = 3 * time.Second

// deviceWatch tells when the device of the TUN is of no use any more: when another program
// removed it, set it down, or took its routes or addresses away. The system drops the routes
// of a device that is set down, so the restart of a network service that knows the device is
// enough. From then on no connection reached the TUN until this program started again. The
// same goes for the rules of auto-redirect, which a restarted firewall often removes together
// with all others.
type deviceWatch struct {
	events   *mdnetlink.Conn
	nft      *mdnetlink.Conn // nil without auto-redirect
	nftTable string
	lost     func(reason string)
	index    int
	family   int
	table    int
	start    deviceState

	access sync.Mutex
	down   time.Time
	closed bool
}

type deviceState struct{ exists, up, address, routes bool }

// watchDevice calls lost once, at most, and not any more after Close. nftTable is empty without
// auto-redirect.
func watchDevice(options tun.Options, nftTable string, lost func(reason string)) *deviceWatch {
	link, err := netlink.LinkByName(options.Name)
	if err != nil {
		log.Debugln("[TUN] not watching the device: %s", err)
		return nil
	}
	w := &deviceWatch{lost: lost, index: link.Attrs().Index, family: unix.AF_INET, table: options.IPRoute2TableIndex}
	if len(options.Inet4Address) == 0 {
		w.family = unix.AF_INET6
	}
	w.events, err = mdnetlink.Dial(unix.NETLINK_ROUTE, nil)
	for _, group := range []uint32{unix.RTNLGRP_LINK, unix.RTNLGRP_IPV4_IFADDR, unix.RTNLGRP_IPV6_IFADDR} {
		if err == nil {
			err = w.events.JoinGroup(group)
		}
	}
	if err == nil {
		w.start, err = w.state()
	}
	if err != nil {
		log.Debugln("[TUN] not watching the device: %s", err)
		if w.events != nil {
			_ = w.events.Close()
		}
		return nil
	}
	if nftTable != "" && nftTableExists(nftTable) {
		w.nftTable = nftTable
		w.nft, err = mdnetlink.Dial(unix.NETLINK_NETFILTER, nil)
		if err == nil {
			err = w.nft.JoinGroup(unix.NFNLGRP_NFTABLES)
		}
		if err == nil {
			go w.watch(w.nft, w.checkTable)
		} else {
			log.Debugln("[TUN] not watching nftables: %s", err)
		}
	}
	go w.watch(w.events, w.check)
	return w
}

// nftTableExists returns true when it can't tell.
func nftTableExists(name string) bool {
	nft, err := nftables.New()
	if err != nil {
		return true
	}
	defer nft.CloseLasting()
	_, err = nft.ListTableOfFamily(name, nftables.TableFamilyINet)
	return !errors.Is(err, os.ErrNotExist)
}

func (w *deviceWatch) checkTable() {
	if nftTableExists(w.nftTable) {
		return
	}
	w.access.Lock()
	defer w.access.Unlock()
	if !w.closed {
		w.closeLocked()
		go w.lost("lost its nftables rules")
	}
}

func (w *deviceWatch) watch(events *mdnetlink.Conn, f func()) {
	check := later(f, checkDelay)
	for {
		_, err := events.Receive()
		if w.isClosed() {
			return
		}
		if err != nil { // events might be lost
			time.Sleep(time.Second)
		}
		check()
	}
}

func (w *deviceWatch) isClosed() bool {
	w.access.Lock()
	defer w.access.Unlock()
	return w.closed
}

func (w *deviceWatch) state() (s deviceState, err error) {
	link, err := netlink.LinkByIndex(w.index)
	if errors.As(err, &netlink.LinkNotFoundError{}) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	s.exists = true
	s.up = link.Attrs().Flags&net.FlagUp != 0
	addresses, err := netlink.AddrList(link, w.family)
	if err != nil {
		return s, err
	}
	s.address = len(addresses) > 0
	routes, err := netlink.RouteListFiltered(w.family, &netlink.Route{LinkIndex: w.index, Table: w.table}, netlink.RT_FILTER_OIF|netlink.RT_FILTER_TABLE)
	s.routes = len(routes) > 0
	return s, err
}

// missing says what is wrong compared to the start, if anything.
func (s deviceState) missing(start deviceState) string {
	switch {
	case start.exists && !s.exists:
		return "was removed"
	case start.up && !s.up:
		return "was set down"
	case start.address && !s.address:
		return "lost its address"
	case start.routes && !s.routes:
		return "lost its routes"
	}
	return ""
}

func (w *deviceWatch) check() {
	state, err := w.state()
	if err != nil {
		return
	}
	reason := state.missing(w.start)

	w.access.Lock()
	defer w.access.Unlock()
	if w.closed {
		return
	}
	if reason != "" && state.exists && !state.up {
		if w.down.IsZero() {
			w.down = time.Now()
			time.AfterFunc(downGrace, w.check)
			return
		}
		if time.Since(w.down) < downGrace {
			return
		}
	} else {
		w.down = time.Time{}
	}
	if reason != "" {
		w.closeLocked()
		go w.lost(reason)
	}
}

func (w *deviceWatch) closeLocked() {
	w.closed = true
	_ = w.events.Close()
	if w.nft != nil {
		_ = w.nft.Close()
	}
}

func (w *deviceWatch) Close() error {
	if w == nil {
		return nil
	}
	w.access.Lock()
	defer w.access.Unlock()
	if !w.closed {
		w.closeLocked()
	}
	return nil
}
