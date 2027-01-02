// Package realm sends the STUN queries of hysteria2 realms.
//
// sing-quic waits up to 6.5 seconds until every one of a realm's STUN servers has
// answered, although any of them would do, and fails when it can't resolve one of them.
// A connection gets 5 seconds, so that a single server that went away makes the realm
// unusable, as does one with an IPv6 address on a host without IPv6. A listener also
// resolves the servers only once.
//
// Here sing-quic gets placeholders for the servers' addresses. A socket returned by Wrap
// sends what goes to one of them to the server's current address, and reads an empty
// answer for every server that can't be reached or takes much longer than another one.
package realm

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/sing-quic/hysteria2/realm"
)

const (
	// placeholderHost is what the placeholders are resolved from.
	placeholderHost = "stun.invalid"
	placeholderPort = 3478
	maxServers      = 200 // what fits into a prefix

	lookupTimeout = 5 * time.Second
	// Queries that are still open this long after another server answered on the same
	// socket have failed. They only help to guess the ports of a symmetric NAT.
	slowTimeout = 500 * time.Millisecond
	// The same for sockets of other dials or of the other address family.
	slowFamilyTimeout = 1500 * time.Millisecond

	headerSize         = 20
	magicCookie        = 0x2112A442
	typeRequest        = 0x0001
	typeErrorResponse  = 0x0111
	transactionIDStart = 8
)

var (
	// prefixes for documentation, nothing else is there
	placeholders4 = netip.MustParsePrefix("192.0.2.0/24")
	placeholders6 = netip.MustParsePrefix("2001:db8::/120")
)

type transactionID [headerSize - transactionIDStart]byte

// STUN are the STUN servers of a realm.
type STUN struct {
	servers []*server
	lookup  realm.Resolver

	access     sync.Mutex
	sockets    map[*packetConn]struct{} // those with open queries
	lastAnswer time.Time
}

// NewSTUN changes options to query the servers by the sockets that Wrap returns.
func NewSTUN(options *realm.Options) *STUN {
	s := &STUN{lookup: options.Resolver, sockets: make(map[*packetConn]struct{})}
	for _, address := range options.STUNServers {
		host, portString, err := net.SplitHostPort(address)
		if err != nil {
			host, portString = address, strconv.Itoa(placeholderPort)
		}
		port, err := strconv.ParseUint(portString, 10, 16)
		if err != nil {
			log.Warnln("[Hysteria2] ignored STUN server with an invalid port: %s", address)
			continue
		}
		if len(s.servers) == maxServers {
			break
		}
		server := &server{host: host, port: uint16(port)}
		if ip, err := netip.ParseAddr(host); err == nil {
			server.literal = ip.Unmap()
		}
		s.servers = append(s.servers, server)
	}
	if len(s.servers) > 0 {
		options.STUNServers = []string{placeholderHost}
		options.Resolver = s.resolvePlaceholders
	}
	return s
}

func (s *STUN) resolvePlaceholders(_ context.Context, _ string, ipv4, ipv6 bool) ([]netip.Addr, error) {
	var addresses []netip.Addr
	address4, address6 := placeholders4.Addr(), placeholders6.Addr()
	for _, server := range s.servers {
		address4, address6 = address4.Next(), address6.Next()
		if ipv4 && (!server.literal.IsValid() || server.literal.Is4()) {
			addresses = append(addresses, address4)
		}
		if ipv6 && (!server.literal.IsValid() || server.literal.Is6()) {
			addresses = append(addresses, address6)
		}
	}
	return addresses, nil
}

// server returns the server that a placeholder stands for.
func (s *STUN) server(placeholder netip.Addr) (server *server, ipv6 bool) {
	var index int
	switch {
	case placeholders4.Contains(placeholder):
		index = int(placeholder.As4()[3])
	case placeholders6.Contains(placeholder):
		index = int(placeholder.As16()[15])
		ipv6 = true
	}
	if index == 0 || index > len(s.servers) {
		return nil, false
	}
	return s.servers[index-1], ipv6
}

type server struct {
	host    string
	port    uint16
	literal netip.Addr

	access     sync.Mutex
	known      [2][]netip.Addr // IPv4 and IPv6, from the latest lookup that worked
	refreshing [2]bool
	next       int // which of them to use, changes when one doesn't answer
}

// address returns what the latest lookup found, if any, while it looks it up again: there
// is no time to wait for a name server that is slow or gone.
func (s *server) address(lookup realm.Resolver, ipv6 bool) (netip.AddrPort, error) {
	if s.literal.IsValid() {
		return netip.AddrPortFrom(s.literal, s.port), nil
	}
	family := 0
	if ipv6 {
		family = 1
	}
	s.access.Lock()
	known := len(s.known[family]) > 0
	refresh := known && !s.refreshing[family]
	if refresh {
		s.refreshing[family] = true
	}
	s.access.Unlock()
	var err error
	if refresh {
		go func() {
			_ = s.update(lookup, family)
			s.access.Lock()
			s.refreshing[family] = false
			s.access.Unlock()
		}()
	} else if !known {
		err = s.update(lookup, family)
	}

	s.access.Lock()
	defer s.access.Unlock()
	if addresses := s.known[family]; len(addresses) > 0 {
		return netip.AddrPortFrom(addresses[s.next%len(addresses)], s.port), nil
	}
	return netip.AddrPort{}, err
}

func (s *server) update(lookup realm.Resolver, family int) error {
	ctx, cancel := context.WithTimeout(context.Background(), lookupTimeout)
	defer cancel()
	addresses, err := lookup(ctx, s.host, family == 0, family == 1)
	if err != nil {
		return err
	}
	var usable []netip.Addr
	for _, address := range addresses {
		if address = address.Unmap(); address.Is6() == (family == 1) {
			usable = append(usable, address)
		}
	}
	if len(usable) == 0 {
		return errors.New("no address")
	}
	s.access.Lock()
	defer s.access.Unlock()
	s.known[family] = usable
	return nil
}

func (s *server) tryNextAddress() {
	s.access.Lock()
	defer s.access.Unlock()
	s.next++
}

// Wrap returns pc for the queries. It must be read from by a single reader.
func (s *STUN) Wrap(pc net.PacketConn) net.PacketConn {
	return &packetConn{PacketConn: pc, stun: s, open: make(map[transactionID]*server)}
}

// Unwrap returns what Wrap got when pc is a result of it, and pc otherwise. The result of
// Wrap must not be used any more.
func Unwrap(pc net.PacketConn) net.PacketConn {
	if c, ok := pc.(*packetConn); ok {
		return c.unwrap()
	}
	return pc
}

type packetConn struct {
	net.PacketConn
	stun *STUN

	access     sync.Mutex
	open       map[transactionID]*server // the queries without an answer
	failed     []transactionID           // answers to read, reading is interrupted until it is empty
	lastAnswer time.Time
	deadline   time.Time // the one the reader has set
	unwrapped  bool
}

func (c *packetConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if len(b) == headerSize && binary.BigEndian.Uint16(b) == typeRequest && isSTUN(b) {
		if udpAddr, ok := addr.(*net.UDPAddr); ok {
			if server, ipv6 := c.stun.server(udpAddr.AddrPort().Addr().Unmap()); server != nil {
				c.query(append([]byte(nil), b...), server, ipv6)
				return len(b), nil
			}
		}
	}
	return c.PacketConn.WriteTo(b, addr)
}

func (c *packetConn) query(request []byte, server *server, ipv6 bool) {
	id := transactionIDOf(request)
	c.stun.access.Lock()
	c.stun.sockets[c] = struct{}{}
	lastAnswer := c.stun.lastAnswer
	c.stun.access.Unlock()
	c.access.Lock()
	_, repeated := c.open[id]
	c.open[id] = server
	if !repeated {
		// another server may have been faster than this loop over the servers
		switch now := time.Now(); {
		case now.Sub(c.lastAnswer) < slowTimeout:
			c.failAfter(slowTimeout, id)
		case now.Sub(lastAnswer) < slowTimeout:
			c.failAfter(slowFamilyTimeout, id)
		}
	}
	c.access.Unlock()

	go func() {
		address, err := server.address(c.stun.lookup, ipv6)
		if err == nil {
			_, err = c.PacketConn.WriteTo(request, net.UDPAddrFromAddrPort(address))
		}
		if err != nil {
			log.Debugln("[Hysteria2] STUN query to %s failed: %s", server.host, err)
			c.fail(id)
		}
	}()
}

func (c *packetConn) failAfter(delay time.Duration, ids ...transactionID) {
	if len(ids) > 0 {
		time.AfterFunc(delay, func() { c.fail(ids...) })
	}
}

func (c *packetConn) fail(ids ...transactionID) {
	c.access.Lock()
	defer c.access.Unlock()
	for _, id := range ids {
		server, ok := c.open[id]
		if !ok {
			continue
		}
		delete(c.open, id)
		server.tryNextAddress()
		if !c.unwrapped {
			c.failed = append(c.failed, id)
		}
	}
	if len(c.failed) > 0 {
		_ = c.PacketConn.SetReadDeadline(time.Unix(1, 0))
	}
}

// openQueries returns the queries without an answer.
func (c *packetConn) openQueries() (ids []transactionID) {
	c.access.Lock()
	defer c.access.Unlock()
	for id := range c.open {
		ids = append(ids, id)
	}
	return
}

func (c *packetConn) answered(id transactionID) {
	now := time.Now()
	c.access.Lock()
	_, ok := c.open[id]
	if ok {
		delete(c.open, id)
		c.lastAnswer = now
	}
	c.access.Unlock()
	if !ok {
		return
	}
	c.failAfter(slowTimeout, c.openQueries()...)

	c.stun.access.Lock()
	c.stun.lastAnswer = now
	delete(c.stun.sockets, c)
	var others []*packetConn
	for other := range c.stun.sockets {
		others = append(others, other)
	}
	c.stun.access.Unlock()
	for _, other := range others {
		other.failAfter(slowFamilyTimeout, other.openQueries()...)
	}
}

func (c *packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		if n := c.readFailed(b); n > 0 {
			return n, net.UDPAddrFromAddrPort(netip.AddrPortFrom(placeholders4.Addr().Next(), placeholderPort)), nil
		}
		n, addr, err := c.PacketConn.ReadFrom(b)
		if err != nil {
			if c.interrupted() {
				continue
			}
			return n, addr, err
		}
		if n >= headerSize && isSTUN(b) {
			c.answered(transactionIDOf(b))
		}
		return n, addr, nil
	}
}

// readFailed reads an empty answer to a query that has failed.
func (c *packetConn) readFailed(b []byte) int {
	c.access.Lock()
	defer c.access.Unlock()
	if len(c.failed) == 0 || len(b) < headerSize {
		return 0
	}
	binary.BigEndian.PutUint16(b, typeErrorResponse)
	binary.BigEndian.PutUint16(b[2:], 0)
	binary.BigEndian.PutUint32(b[4:], magicCookie)
	copy(b[transactionIDStart:], c.failed[0][:])
	c.failed = c.failed[1:]
	if len(c.failed) == 0 {
		c.failed = nil
		_ = c.PacketConn.SetReadDeadline(c.deadline)
	}
	return headerSize
}

func (c *packetConn) interrupted() bool {
	c.access.Lock()
	defer c.access.Unlock()
	return len(c.failed) > 0
}

func (c *packetConn) SetReadDeadline(t time.Time) error {
	c.access.Lock()
	defer c.access.Unlock()
	c.deadline = t
	if len(c.failed) > 0 { // set when they have been read
		return nil
	}
	return c.PacketConn.SetReadDeadline(t)
}

func (c *packetConn) SetDeadline(t time.Time) error {
	if err := c.PacketConn.SetWriteDeadline(t); err != nil {
		return err
	}
	return c.SetReadDeadline(t)
}

func (c *packetConn) unwrap() net.PacketConn {
	c.leave()
	return c.PacketConn
}

// leave ends the queries.
func (c *packetConn) leave() {
	c.stun.access.Lock()
	delete(c.stun.sockets, c)
	c.stun.access.Unlock()
	c.access.Lock()
	defer c.access.Unlock()
	if len(c.failed) > 0 {
		c.failed = nil
		_ = c.PacketConn.SetReadDeadline(c.deadline)
	}
	c.unwrapped = true
}

func (c *packetConn) Close() error {
	c.leave()
	return c.PacketConn.Close()
}

func (c *packetConn) Upstream() any { return c.PacketConn }

func isSTUN(b []byte) bool {
	return binary.BigEndian.Uint32(b[4:]) == magicCookie
}

func transactionIDOf(b []byte) (id transactionID) {
	copy(id[:], b[transactionIDStart:])
	return
}
