//go:build !no_zerotier

package outbound

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	ZT "github.com/metacubex/zerotier-go"
	"github.com/metacubex/zerotier-go/tcpfallback"
	ZTTransport "github.com/metacubex/zerotier-go/transport"
)

const (
	// zeroTierPathSilence is how long nothing may arrive from an address that packets are
	// sent to, before they are sent to a root too, and the sockets are checked.
	zeroTierPathSilence = 3 * time.Second
	zeroTierCheckPeriod = 2 * time.Second
	// zeroTierCheckAgain is when they are checked again after an answer.
	zeroTierCheckAgain = 10 * time.Second
	// zeroTierDeadAfter is how long a check goes on without an answer before the sockets are
	// replaced. The replacements that follow take twice as long each time.
	zeroTierDeadAfter    = 7 * time.Second
	zeroTierMaxDeadAfter = time.Minute
	// zeroTierPathUsed is a bit more than the time between two probes from the node itself.
	zeroTierPathUsed = 15 * time.Second
	// zeroTierPeerTimeout is for the connection to the TCP relay.
	zeroTierPeerTimeout = 10 * time.Second

	zeroTierMaxChecks   = 16
	zeroTierMaxPaths    = 1024
	zeroTierPathExpires = 5 * time.Minute
)

// zeroTierWire notices when the paths to other nodes die.
//
// ZeroTier itself doesn't. It goes on with a path for four minutes after the last packet that
// came from there, for instance when the other node was restarted and uses another port since
// then. And when a NAT or a firewall on the way drops the packets of our ports, or the
// interface that they are bound to is gone, it needs ten minutes to replace one of them.
type zeroTierWire struct {
	name      string
	dialer    ZTTransport.Dialer
	transport ZT.WireSender
	fixed     [2]int // the configured ports, or 0
	fallback  bool   // whether the transport uses the TCP relay when nothing arrives
	encrypted bool

	mu         sync.Mutex
	roots      map[netip.AddrPort]ZT.Identity
	paths      map[netip.AddrPort]*zeroTierPath
	sockets    map[*zeroTierSocket]struct{}
	conns      map[*zeroTierConn]struct{}
	waiting    time.Time // since the first packet that was sent after the last one arrived
	dialFailed time.Time
	dialErr    error

	checking  time.Time // since the first check that wasn't answered, zero without
	answered  time.Time
	keys      map[ZT.Address][ZT.SymmetricKeySize]byte
	deadAfter time.Duration
}

type zeroTierPath struct {
	node     ZT.Address
	waiting  time.Time // like zeroTierWire.waiting
	sent     time.Time
	received time.Time
	socket   int64
}

// newZeroTierWire puts itself between the transport of config and its dialer.
func newZeroTierWire(name string, config ZTTransport.Config, encryptedHello bool) (*zeroTierWire, *ZTTransport.Transport, error) {
	w := &zeroTierWire{
		name:      name,
		dialer:    config.Dialer,
		fixed:     [2]int{config.PrimaryPort, config.SecondaryPort},
		fallback:  config.TCPFallbackMode == ZTTransport.TCPFallbackAuto,
		encrypted: encryptedHello,
		roots:     make(map[netip.AddrPort]ZT.Identity),
		paths:     make(map[netip.AddrPort]*zeroTierPath),
		sockets:   make(map[*zeroTierSocket]struct{}),
		conns:     make(map[*zeroTierConn]struct{}),
		keys:      make(map[ZT.Address][ZT.SymmetricKeySize]byte),
		deadAfter: zeroTierDeadAfter,
	}
	config.Dialer = w
	transport, err := ZTTransport.New(config)
	if err != nil {
		return nil, nil, err
	}
	w.transport = transport
	return w, transport, nil
}

// Send implements ZT.WireSender.
//
// A packet has the address of its destination in clear, and a root forwards those for others.
// The first ones make it tell both sides where the other one is now.
func (w *zeroTierWire) Send(localSocket int64, remote netip.AddrPort, packet []byte) error {
	now := time.Now()
	root, socket, silent := w.sent(localSocket, remote, packet, now)
	if w.paused(now) {
		return nil
	}
	err := w.transport.Send(localSocket, remote, packet)
	if silent && !isZeroTierHello(packet) {
		if rootErr := w.transport.Send(socket, root, packet); err != nil {
			err = rootErr
		}
	}
	return err
}

func isZeroTierFragment(packet []byte) bool {
	const fragmentIndicator = 0xff
	return len(packet) < ZT.PacketMinSize || packet[ZT.PacketSourceOffset] == fragmentIndicator
}

// isZeroTierHello reports whether packet is a probe of a path rather than for the node. Those
// are the only ones that aren't encrypted.
func isZeroTierHello(packet []byte) bool {
	const cipherMask = 0x38
	return !isZeroTierFragment(packet) && packet[ZT.PacketFlagsOffset]&cipherMask == 0
}

// sent returns the root to send the packet to as well, if remote is silent.
func (w *zeroTierWire) sent(localSocket int64, remote netip.AddrPort, packet []byte, now time.Time) (root netip.AddrPort, socket int64, silent bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	path := w.paths[remote]
	if path == nil {
		if len(w.paths) >= zeroTierMaxPaths {
			for address, old := range w.paths {
				if now.Sub(old.sent) >= zeroTierPathExpires {
					delete(w.paths, address)
				}
			}
		}
		path = &zeroTierPath{socket: ZT.AnyLocalSocket}
		w.paths[remote] = path
	}
	if !isZeroTierFragment(packet) {
		path.node, _ = ZT.AddressFromBytes(packet[ZT.PacketDestOffset:ZT.PacketSourceOffset])
	}
	path.sent = now
	if localSocket != ZT.AnyLocalSocket {
		path.socket = localSocket
	}
	if path.waiting.IsZero() {
		path.waiting = now
	}
	if w.waiting.IsZero() {
		w.waiting = now
	}
	if now.Sub(path.waiting) < zeroTierPathSilence {
		return
	}
	if _, isRoot := w.roots[remote]; isRoot {
		return
	}
	var newest time.Time
	for address := range w.roots {
		if path := w.paths[address]; path != nil && path.received.After(newest) {
			root, socket, silent, newest = address, path.socket, true, path.received
		}
	}
	return
}

func (w *zeroTierWire) received(remote netip.AddrPort, data []byte) {
	now := time.Now()
	w.mu.Lock()
	w.waiting = time.Time{}
	if path := w.paths[remote]; path != nil {
		path.waiting, path.received = time.Time{}, now
	}
	checking := !w.checking.IsZero()
	w.mu.Unlock()
	if checking && w.isAnswer(data) {
		w.mu.Lock()
		w.checking, w.answered, w.deadAfter = time.Time{}, now, zeroTierDeadAfter
		w.mu.Unlock()
	}
}

// isAnswer reports whether data is an answer to a HELLO. Other packets don't prove that ours
// arrive, the other nodes go on sending for some minutes.
func (w *zeroTierWire) isAnswer(data []byte) bool {
	if isZeroTierFragment(data) {
		return false
	}
	packet, err := ZT.ParsePacket(data)
	if err != nil {
		return false
	}
	w.mu.Lock()
	key, ok := w.keys[packet.Source()]
	w.mu.Unlock()
	if !ok || packet.Dearmor(key[:]) != nil || packet.Uncompress() != nil {
		return false
	}
	payload := packet.Payload()
	return packet.Verb() == ZT.VerbOK && len(payload) > 0 && ZT.Verb(payload[0]) == ZT.VerbHello
}

// silence returns for how long nothing has arrived although something was sent.
func (w *zeroTierWire) silence(now time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.waiting.IsZero() {
		return 0
	}
	return now.Sub(w.waiting)
}

// paused reports whether to send nothing for a moment. The transport only connects to the
// TCP relay with the first packet after such a pause, and connections that are retried all
// the time would leave none.
func (w *zeroTierWire) paused(now time.Time) bool {
	if !w.fallback {
		return false
	}
	silence := w.silence(now)
	return silence > tcpfallback.FallbackAfter && silence%(4*tcpfallback.ConnectAfter) < 2*tcpfallback.ConnectAfter
}

func (w *zeroTierWire) setRoots(roots []ZT.WorldRoot) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.roots = make(map[netip.AddrPort]ZT.Identity, len(roots))
	for _, root := range roots {
		for _, endpoint := range root.Endpoints {
			w.roots[netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())] = root.Identity
		}
	}
}

// run is for as long as node uses w.
func (w *zeroTierWire) run(ctx context.Context, node *ZT.Node, network uint64) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var checked, answered time.Time
	for {
		roots := node.Planet().Roots
		for _, moon := range node.Moons() {
			roots = append(roots, moon.Roots...)
		}
		w.setRoots(roots)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		now := time.Now()
		if last := w.lastAnswer(); last != answered {
			answered = last
			// A node that was restarted also forgot that we belong to the network and which
			// multicast groups we are in, so it doesn't find us to send something back. This
			// removes none, but makes our node tell it within 5 seconds rather than a minute.
			_ = node.UnsubscribeMulticast(network, ZT.MulticastGroup{})
		}
		check, replace := w.state(now)
		if replace {
			log.Debugln("[ZeroTier](%s) no answer from any node, use other ports", w.name)
			w.replaceSockets(ctx)
		}
		if check && now.Sub(checked) >= zeroTierCheckPeriod {
			checked = now
			w.check(node, now)
		}
	}
}

func (w *zeroTierWire) lastAnswer() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.answered
}

// state returns whether the sockets are to be checked and replaced now.
func (w *zeroTierWire) state(now time.Time) (check, replace bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.checking.IsZero() {
		if now.Sub(w.answered) < zeroTierCheckAgain {
			return false, false
		}
		for _, path := range w.paths {
			if !path.waiting.IsZero() && now.Sub(path.waiting) >= zeroTierPathSilence && now.Sub(path.sent) < zeroTierPathUsed {
				w.checking = now
				return true, false
			}
		}
		return false, false
	}
	if now.Sub(w.checking) < w.deadAfter {
		return true, false
	}
	w.checking = now
	if w.deadAfter *= 2; w.deadAfter > zeroTierMaxDeadAfter {
		w.deadAfter = zeroTierMaxDeadAfter
	}
	return true, true
}

// check sends a HELLO to the nodes that are in use. The roots also learn from it who we are
// and where, which they forget when they are restarted. The node would tell them after a
// minute, and until then they ignore everything else.
func (w *zeroTierWire) check(node *ZT.Node, now time.Time) {
	type target struct {
		remote   netip.AddrPort
		address  ZT.Address
		identity ZT.Identity
	}
	var targets []target
	w.mu.Lock()
	others := 0
	for remote, path := range w.paths {
		if root, isRoot := w.roots[remote]; isRoot {
			targets = append(targets, target{remote, root.Address(), root})
		} else if now.Sub(path.sent) < zeroTierPathUsed && others < zeroTierMaxChecks {
			others++
			targets = append(targets, target{remote: remote, address: path.node})
		}
	}
	w.mu.Unlock()
	for _, t := range targets {
		if t.identity.Address().IsZero() {
			identity, known := node.PeerIdentity(t.address)
			if !known {
				continue
			}
			t.identity = identity
		}
		w.mu.Lock()
		key, known := w.keys[t.address]
		w.mu.Unlock()
		if !known {
			var err error
			if key, err = node.Identity().Agree(t.identity); err != nil {
				continue
			}
			w.mu.Lock()
			if len(w.keys) >= zeroTierMaxPaths {
				w.keys = make(map[ZT.Address][ZT.SymmetricKeySize]byte)
			}
			w.keys[t.address] = key
			w.mu.Unlock()
		}
		hello, err := newZeroTierHello(node.Identity(), t.identity, key[:], w.encrypted, now)
		if err == nil {
			err = w.transport.Send(ZT.AnyLocalSocket, t.remote, hello)
		}
		if err != nil {
			log.Debugln("[ZeroTier](%s) check %s: %v", w.name, t.remote, err)
		}
	}
}

func newZeroTierHello(from, to ZT.Identity, key []byte, encrypted bool, now time.Time) ([]byte, error) {
	packet, err := ZT.NewPacket(to.Address(), from.Address(), ZT.VerbHello)
	if err != nil {
		return nil, err
	}
	// Any error stays with the packet.
	_ = packet.Append(ZT.ProtocolVersion, ZT.NodeVersionMajor, ZT.NodeVersionMinor)
	_ = packet.AppendUint16(ZT.NodeVersionRevision)
	_ = packet.AppendUint64(uint64(now.UnixMilli()))
	_ = packet.Append(from.AppendBinary(nil, false)...)
	if encrypted {
		err = packet.ArmorExtended(key, to)
	} else {
		err = packet.Armor(key, false)
	}
	if err != nil {
		return nil, err
	}
	return packet.Bytes(), nil
}

func (w *zeroTierWire) replaceSockets(ctx context.Context) {
	w.mu.Lock()
	sockets := make([]*zeroTierSocket, 0, len(w.sockets))
	for socket := range w.sockets {
		sockets = append(sockets, socket)
	}
	conns := make([]*zeroTierConn, 0, len(w.conns))
	for conn := range w.conns {
		conns = append(conns, conn)
	}
	w.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close() // the next packet opens another one
	}
	for _, socket := range sockets {
		if err := socket.replace(ctx); err != nil {
			log.Debugln("[ZeroTier](%s) replace socket: %v", w.name, err)
		}
	}
}

// ListenPacket implements ZTTransport.Dialer.
func (w *zeroTierWire) ListenPacket(ctx context.Context, network, address string, remote netip.AddrPort) (net.PacketConn, error) {
	conn, err := w.dialer.ListenPacket(ctx, network, address, remote)
	if err != nil {
		return nil, err
	}
	socket := &zeroTierSocket{wire: w, network: network, address: address, conn: conn}
	w.mu.Lock()
	w.sockets[socket] = struct{}{}
	w.mu.Unlock()
	return socket, nil
}

// DialContext implements ZTTransport.Dialer. It is for the TCP relay, and for UDP through
// another proxy.
func (w *zeroTierWire) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if network != "udp" {
		conn, err := w.dialer.DialContext(dialer.WithPeerTimeout(ctx, zeroTierPeerTimeout), network, address)
		if err != nil {
			return nil, err
		}
		c := &zeroTierConn{Conn: conn, wire: w}
		w.mu.Lock()
		w.conns[c] = struct{}{}
		w.mu.Unlock()
		return c, nil
	}
	remote, err := netip.ParseAddrPort(address)
	if err != nil {
		return nil, err
	}
	// The node waits for it meanwhile, with all its packets.
	w.mu.Lock()
	failed, dialErr := w.dialFailed, w.dialErr
	w.mu.Unlock()
	if dialErr != nil && time.Since(failed) < time.Second {
		return nil, dialErr
	}
	dialCtx, cancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
	defer cancel()
	conn, err := w.dialer.DialContext(dialCtx, network, address)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dialFailed, w.dialErr = time.Now(), err
	if err != nil {
		return nil, err
	}
	c := &zeroTierConn{Conn: conn, wire: w, remote: remote}
	w.conns[c] = struct{}{}
	return c, nil
}

type zeroTierConn struct {
	net.Conn
	wire   *zeroTierWire
	remote netip.AddrPort // not for the TCP relay
	record bytes.Buffer   // from the TCP relay
}

func (c *zeroTierConn) Read(b []byte) (int, error) {
	if c.remote.IsValid() {
		n, err := c.Conn.Read(b)
		if n > 0 {
			c.wire.received(c.remote, b[:n])
		}
		return n, err
	}
	if c.record.Len() == 0 {
		record, err := tcpfallback.ReadRecord(io.TeeReader(c.Conn, &c.record))
		if err != nil {
			return 0, err
		}
		c.wire.received(record.Remote, record.Packet)
	}
	return c.record.Read(b)
}

func (c *zeroTierConn) Close() error {
	c.wire.mu.Lock()
	delete(c.wire.conns, c)
	c.wire.mu.Unlock()
	return c.Conn.Close()
}

// zeroTierSocket is a socket for all nodes that can move to another port.
type zeroTierSocket struct {
	wire             *zeroTierWire
	network, address string

	mu          sync.RWMutex
	conn        net.PacketConn
	closed      bool
	readBuffer  int
	writeBuffer int
}

func (s *zeroTierSocket) current() net.PacketConn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

func (s *zeroTierSocket) replace(ctx context.Context) error {
	old := s.current()
	host, _, err := net.SplitHostPort(s.address)
	if err != nil {
		return err
	}
	address := net.JoinHostPort(host, "0")
	if local, ok := old.LocalAddr().(*net.UDPAddr); ok && local.Port != 0 && (local.Port == s.wire.fixed[0] || local.Port == s.wire.fixed[1]) {
		return old.Close() // the transport opens it again, now maybe on another interface
	}
	conn, err := s.wire.dialer.ListenPacket(ctx, s.network, address, netip.AddrPort{})
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return conn.Close()
	}
	s.conn = conn
	readBuffer, writeBuffer := s.readBuffer, s.writeBuffer
	s.mu.Unlock()
	setZeroTierBuffers(conn, readBuffer, writeBuffer)
	return old.Close()
}

func setZeroTierBuffers(conn net.PacketConn, read, write int) (err error) {
	if c, ok := conn.(interface{ SetReadBuffer(int) error }); ok && read > 0 {
		err = c.SetReadBuffer(read)
	}
	if c, ok := conn.(interface{ SetWriteBuffer(int) error }); ok && write > 0 {
		err = c.SetWriteBuffer(write)
	}
	return err
}

func (s *zeroTierSocket) SetReadBuffer(bytes int) error {
	s.mu.Lock()
	s.readBuffer = bytes
	s.mu.Unlock()
	return setZeroTierBuffers(s.current(), bytes, 0)
}

func (s *zeroTierSocket) SetWriteBuffer(bytes int) error {
	s.mu.Lock()
	s.writeBuffer = bytes
	s.mu.Unlock()
	return setZeroTierBuffers(s.current(), 0, bytes)
}

func (s *zeroTierSocket) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		conn := s.current()
		n, addr, err := conn.ReadFrom(b)
		if err != nil {
			if s.current() != conn {
				continue
			}
			return n, addr, err
		}
		if udpAddr, ok := addr.(*net.UDPAddr); ok {
			remote := udpAddr.AddrPort()
			s.wire.received(netip.AddrPortFrom(remote.Addr().Unmap(), remote.Port()), b[:n])
		}
		return n, addr, nil
	}
}

func (s *zeroTierSocket) WriteTo(b []byte, addr net.Addr) (int, error) {
	return s.current().WriteTo(b, addr)
}

func (s *zeroTierSocket) Close() error {
	s.wire.mu.Lock()
	delete(s.wire.sockets, s)
	s.wire.mu.Unlock()
	s.mu.Lock()
	s.closed = true
	conn := s.conn
	s.mu.Unlock()
	return conn.Close()
}

func (s *zeroTierSocket) LocalAddr() net.Addr                { return s.current().LocalAddr() }
func (s *zeroTierSocket) SetDeadline(t time.Time) error      { return s.current().SetDeadline(t) }
func (s *zeroTierSocket) SetReadDeadline(t time.Time) error  { return s.current().SetReadDeadline(t) }
func (s *zeroTierSocket) SetWriteDeadline(t time.Time) error { return s.current().SetWriteDeadline(t) }

var (
	_ ZT.WireSender      = (*zeroTierWire)(nil)
	_ ZTTransport.Dialer = (*zeroTierWire)(nil)
)
