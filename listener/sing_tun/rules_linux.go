//go:build linux && !android

package sing_tun

import (
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"

	"github.com/mdlayher/netlink"
	"github.com/mdlayher/netlink/nlenc"
	tun "github.com/metacubex/sing-tun"
	"golang.org/x/exp/slices"
	"golang.org/x/sys/unix"
)

// ruleKeeper puts the routing rules of the TUN back when something removed them. Above
// all systemd-networkd does, with all rules it doesn't know, when it starts again after an
// update. From then on no connection reached the TUN until the next reload.
type ruleKeeper struct {
	events *netlink.Conn
	owned  func(priority int) bool

	access sync.Mutex
	rules  []rule
	closed bool
}

// rule is one as the system reports and takes it: a header and its attributes.
type rule []byte

const ruleHeaderLen = 12

func (r rule) family() byte { return r[0] }

func (r rule) priority() int {
	attributes, err := netlink.UnmarshalAttributes(r[ruleHeaderLen:])
	if err != nil {
		return 0
	}
	for _, attribute := range attributes {
		if attribute.Type == unix.FRA_PRIORITY && len(attribute.Data) == 4 {
			return int(nlenc.Uint32(attribute.Data))
		}
	}
	return 0
}

// keepRules is to be called when the TUN has set its rules. Close the result before those
// are removed.
func keepRules(options tun.Options) *ruleKeeper {
	if !options.AutoRoute || options.FileDescriptor != 0 {
		return nil
	}
	start := options.IPRoute2RuleIndex
	k := &ruleKeeper{owned: func(priority int) bool { // as in tun.NativeTun
		return priority >= start && priority <= start+10 ||
			options.AutoRedirectMarkMode && priority == options.IPRoute2AutoRedirectFallbackRuleIndex
	}}
	var err error
	k.events, err = netlink.Dial(unix.NETLINK_ROUTE, nil)
	if err == nil {
		err = k.events.JoinGroup(unix.RTNLGRP_IPV4_RULE)
	}
	if err == nil {
		_ = k.events.JoinGroup(unix.RTNLGRP_IPV6_RULE)
		k.rules, err = k.list()
	}
	if err != nil || len(k.rules) == 0 {
		log.Debugln("[TUN] not keeping the routing rules: %v", err)
		if k.events != nil {
			_ = k.events.Close()
		}
		return nil
	}
	go k.watch()
	return k
}

func (k *ruleKeeper) watch() {
	check := later(k.check, checkDelay)
	for {
		_, err := k.events.Receive()
		k.access.Lock()
		closed := k.closed
		k.access.Unlock()
		if closed {
			return
		}
		if err != nil { // events might be lost
			time.Sleep(time.Second)
		}
		check()
	}
}

// list returns the rules with a priority of the TUN.
func (k *ruleKeeper) list() (rules []rule, err error) {
	conn, err := netlink.Dial(unix.NETLINK_ROUTE, nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	messages, err := conn.Execute(netlink.Message{
		Header: netlink.Header{Type: unix.RTM_GETRULE, Flags: netlink.Request | netlink.Dump},
		Data:   make([]byte, ruleHeaderLen),
	})
	if err != nil {
		return nil, err
	}
	for _, message := range messages {
		if len(message.Data) < ruleHeaderLen {
			continue
		}
		r := rule(message.Data)
		if (r.family() == unix.AF_INET || r.family() == unix.AF_INET6) && k.owned(r.priority()) {
			rules = append(rules, r)
		}
	}
	return rules, nil
}

// missing returns the rules to put back: those of a family that lost all of them. When
// there are some, another program might have put its own there.
func missing(saved, present []rule) (rules []rule) {
	for _, r := range saved {
		if !slices.ContainsFunc(present, func(other rule) bool { return other.family() == r.family() }) {
			rules = append(rules, r)
		}
	}
	return rules
}

func (k *ruleKeeper) check() {
	k.access.Lock()
	defer k.access.Unlock()
	if k.closed {
		return
	}
	present, err := k.list()
	if err != nil {
		return
	}
	lost := missing(k.rules, present)
	if len(lost) == 0 {
		return
	}
	conn, err := netlink.Dial(unix.NETLINK_ROUTE, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	for _, r := range lost {
		if _, e := conn.Execute(r.message()); e != nil {
			err = e
		}
	}
	if err != nil {
		log.Errorln("[TUN] put the routing rules back: %s", err)
		return
	}
	log.Warnln("[TUN] the routing rules were removed by another program, put them back")
}

// message returns a request that adds the rule.
func (r rule) message() netlink.Message {
	data := slices.Clone(r)
	// The other flags tell about its state.
	flags := nlenc.Uint32(data[8:ruleHeaderLen])
	nlenc.PutUint32(data[8:ruleHeaderLen], flags&unix.FIB_RULE_INVERT)
	return netlink.Message{
		Header: netlink.Header{
			Type:  unix.RTM_NEWRULE,
			Flags: netlink.Request | netlink.Create | netlink.Excl | netlink.Acknowledge,
		},
		Data: data,
	}
}

func (k *ruleKeeper) Close() error {
	if k == nil {
		return nil
	}
	k.access.Lock()
	defer k.access.Unlock()
	if k.closed {
		return nil
	}
	k.closed = true
	return k.events.Close()
}
