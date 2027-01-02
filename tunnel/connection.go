package tunnel

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type packetSender struct {
	ctx    context.Context
	cancel context.CancelFunc
	ch     chan C.PacketAdapter

	firstReplyBy time.Time // only accessed by Process
	unanswered   unansweredPackets

	created time.Time
	conn    atomic.Pointer[C.PacketConn] // set by Process
	writing atomic.Int64                 // since when in unix nanoseconds, 0 without a write

	// destination NAT mapping
	originToTarget map[string]netip.Addr
	targetToOrigin map[netip.Addr]origin
	mappingMutex   sync.Mutex
}

// origin is the address that the client knows a target by.
type origin struct {
	addr netip.Addr
	used time.Time // when the client sent to it last
}

const (
	// unansweredTimeout is how long an active session may send without any reply
	// before it gets a new outbound connection. Its path can die for good (the network
	// changed, a NAT or the proxy server forgot it) and applications like games and
	// calls go on sending from the same port, which would keep it alive forever.
	unansweredTimeout = 30 * time.Second
	// unansweredTimeoutOneWay is for sessions that never got a reply.
	unansweredTimeoutOneWay = 2 * time.Minute
	// unansweredMaxPause ends the count. Keepalives, that nobody answers, are sent every
	// 15 seconds or less often, and the peer may rely on the port they come from.
	unansweredMaxPause = 10 * time.Second
	// unansweredAfterChange is for a session from before the network changed. Its socket
	// may be bound to an interface that isn't connected anymore.
	unansweredAfterChange = 3 * time.Second
	// unansweredFailing is for a session whose packets all fail to be sent. The upload of
	// some transports can break while the download goes on waiting.
	unansweredFailing = 10 * time.Second
	// originPause is how long the client must not have sent to an origin before another one
	// with the same target gets the replies. Each name has its own fake IP, and an
	// application may get a port that another one just used for a name on the same server.
	originPause = 5 * time.Second
)

// unansweredPackets tells how long packets are sent without a reply.
type unansweredPackets struct {
	received int64
	since    time.Time
	last     time.Time

	networkChange  time.Time // the last one seen
	changeSince    time.Time // when the first packet after it was sent, zero once answered
	changeReceived int64

	failingSince    time.Time // zero once a packet was sent
	failingReceived int64
}

// failed is like sent for a packet that could not be sent.
func (u *unansweredPackets) failed(now time.Time, received int64) bool {
	if u.failingSince.IsZero() || u.failingReceived != received {
		u.failingSince, u.failingReceived = now, received
	}
	return now.Sub(u.failingSince) >= unansweredFailing
}

// sentAfter is like sent for a network change. Every session is only renewed once for it,
// as the new one starts after the change.
func (u *unansweredPackets) sentAfter(change, now time.Time, received int64) bool {
	if u.last.IsZero() {
		u.networkChange = change
	}
	if !u.networkChange.Equal(change) {
		u.networkChange, u.changeSince, u.changeReceived = change, now, received
	}
	if u.changeReceived != received {
		u.changeSince = time.Time{}
	}
	return !u.changeSince.IsZero() && now.Sub(u.changeSince) >= unansweredAfterChange
}

// checkWrite is called for each packet that comes. Some transports send in step with the
// server, so a write on a dead path blocks until that times out, and no further packet
// would be counted as unanswered.
func (s *packetSender) checkWrite() {
	since := s.writing.Load()
	if since == 0 {
		return
	}
	stuck := time.Duration(time.Now().UnixNano() - since)
	if stuck < unansweredAfterChange || (stuck < unansweredTimeout && !iface.LastChange().After(s.created)) {
		return
	}
	// It still counts as stuck: when the other direction works, the next packet from there
	// sets a new deadline, and the packet after this one has to end the session again.
	if conn := s.conn.Load(); conn != nil && s.writing.CompareAndSwap(since, since-1) {
		log.Debugln("[UDP] sending is stuck, reconnecting")
		_ = (*conn).SetReadDeadline(time.Now()) // like for unanswered packets
	}
}

// sent returns true when the session should get a new outbound connection. received is
// the number of bytes that the session got so far.
func (u *unansweredPackets) sent(now time.Time, received int64) bool {
	if u.received != received || now.Sub(u.last) > unansweredMaxPause {
		u.received, u.since = received, now
	}
	u.last = now
	timeout := unansweredTimeout
	if received == 0 {
		timeout = unansweredTimeoutOneWay
	}
	return now.Sub(u.since) >= timeout
}

// newPacketSender return a chan based C.PacketSender
// It ensures that packets can be sent sequentially and without blocking
func newPacketSender() C.PacketSender {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan C.PacketAdapter, senderCapacity)
	return &packetSender{
		ctx:    ctx,
		cancel: cancel,
		ch:     ch,

		created: time.Now(),

		originToTarget: make(map[string]netip.Addr),
		targetToOrigin: make(map[netip.Addr]origin),
	}
}

func (s *packetSender) AddMapping(originMetadata *C.Metadata, metadata *C.Metadata) {
	s.mappingMutex.Lock()
	defer s.mappingMutex.Unlock()
	originKey := originMetadata.String()
	originAddr := originMetadata.DstIP
	targetAddr := metadata.DstIP
	if addr := s.originToTarget[originKey]; !addr.IsValid() { // overwrite only if the record is illegal
		s.originToTarget[originKey] = targetAddr
	}
	s.useOrigin(targetAddr, originAddr, time.Now())
}

// useOrigin is called with mappingMutex held for each packet to the target.
func (s *packetSender) useOrigin(target, addr netip.Addr, now time.Time) {
	if old := s.targetToOrigin[target]; !old.addr.IsValid() || old.addr == addr || now.Sub(old.used) >= originPause {
		s.targetToOrigin[target] = origin{addr, now}
	}
}

func (s *packetSender) RestoreReadFrom(addr netip.Addr) netip.Addr {
	s.mappingMutex.Lock()
	defer s.mappingMutex.Unlock()
	if originAddr := s.targetToOrigin[addr].addr; originAddr.IsValid() {
		return originAddr
	}
	return addr
}

func (s *packetSender) processPacket(pc C.PacketConn, packet C.PacketAdapter) {
	defer packet.Drop()
	metadata := packet.Metadata()

	var addr *net.UDPAddr

	s.mappingMutex.Lock()
	targetAddr := s.originToTarget[metadata.String()]
	if targetAddr.IsValid() {
		s.useOrigin(targetAddr, metadata.DstIP, time.Now())
	}
	s.mappingMutex.Unlock()

	if targetAddr.IsValid() {
		addr = net.UDPAddrFromAddrPort(netip.AddrPortFrom(targetAddr, metadata.DstPort))
	}

	if addr == nil {
		originMetadata := metadata  // save origin metadata
		metadata = metadata.Clone() // don't modify PacketAdapter's metadata

		_ = preHandleMetadata(metadata) // error was pre-checked
		metadata = metadata.Pure()
		if metadata.Host != "" {
			// Resolution runs in the ordered send loop. Bound each lookup so
			// one missing answer cannot block every other destination.
			ctx, cancel := context.WithTimeout(s.ctx, resolver.DefaultDNSTimeout)
			err := pc.ResolveUDP(ctx, metadata)
			cancel()
			if err != nil {
				log.Warnln("[UDP] Resolve Ip error: %s", err)
				return
			}
		}

		if !metadata.DstIP.IsValid() {
			log.Warnln("[UDP] Destination ip not valid: %#v", metadata)
			return
		}
		s.AddMapping(originMetadata, metadata)
		addr = metadata.UDPAddr()
	}
	_ = s.handleUDPToRemote(packet, pc, addr)
}

func (s *packetSender) Process(pc C.PacketConn, proxy C.WriteBackProxy) {
	s.conn.Store(&pc)
	for {
		select {
		case <-s.ctx.Done():
			return // sender closed
		case packet := <-s.ch:
			if proxy != nil {
				proxy.UpdateWriteBack(packet)
			}
			s.processPacket(pc, packet)
		}
	}
}

func (s *packetSender) dropAll() {
	for {
		select {
		case data := <-s.ch:
			data.Drop() // drop all data still in chan
		default:
			return // no data, exit goroutine
		}
	}
}

func (s *packetSender) Send(packet C.PacketAdapter) {
	s.checkWrite()
	select {
	case <-s.ctx.Done():
		packet.Drop() // sender closed before Send()
		return
	default:
	}

	select {
	case s.ch <- packet:
		// put ok, so don't drop packet, will process by other side of chan
	case <-s.ctx.Done():
		packet.Drop() // sender closed when putting data to chan
	default:
		packet.Drop() // chan is full
	}
}

func (s *packetSender) Close() {
	s.cancel()
	s.dropAll()
}

func (s *packetSender) DoSniff(metadata *C.Metadata) error { return nil }

func (s *packetSender) handleUDPToRemote(packet C.UDPPacket, pc C.PacketConn, addr *net.UDPAddr) error {
	if addr == nil {
		return errors.New("udp addr invalid")
	}

	// Retransmissions must not keep an unanswered Smart DNS or QUIC
	// mapping alive indefinitely. Resume normal idle expiry after a reply.
	tracker, ok := pc.(statistic.Tracker)
	if ok {
		start, received := time.Now(), tracker.Info().DownloadTotal.Load()
		changed := s.unanswered.sentAfter(iface.LastChange(), start, received) // before sent
		if s.unanswered.sent(start, received) || changed {
			log.Debugln("[UDP] no reply from %s, reconnecting", addr)
			_ = pc.SetReadDeadline(start) // ends the session, the next packet starts a new one
			return nil
		}
	}
	s.writing.Store(time.Now().UnixNano())
	_, err := pc.WriteTo(packet.Data(), addr)
	s.writing.Store(0)
	now := time.Now()
	s.unanswered.last = now // a write that blocks is no pause
	if err != nil {
		if ok && s.unanswered.failed(now, tracker.Info().DownloadTotal.Load()) {
			log.Debugln("[UDP] can't send to %s, reconnecting: %s", addr, err)
			_ = pc.SetReadDeadline(now) // like for unanswered packets
		}
		return err
	}
	s.unanswered.failingSince = time.Time{}
	idle := now.Add(udpTimeout)
	if ok {
		info := tracker.Info()
		if addr.Port == 53 || addr.Port == 443 {
			if info.Metadata.WildcardTarget != "" && int(info.Metadata.DstPort) == addr.Port && info.DownloadTotal.Load() == 0 {
				if s.firstReplyBy.IsZero() {
					s.firstReplyBy = now.Add(2 * C.DefaultUDPTimeout)
				}
				_ = pc.SetReadDeadline(s.firstReplyBy)
				if info.DownloadTotal.Load() == 0 {
					return nil
				}
			}
		}
	}
	_ = pc.SetReadDeadline(idle)

	return nil
}

func handleUDPToLocal(writeBack C.WriteBack, pc C.PacketConn, sender C.PacketSender, key string, oAddrPort netip.AddrPort) {
	defer func() {
		sender.Close()
		closeAllLocalCoon(key)
		natTable.Delete(key)
		// Last, as it may block for long: closing a stream waits for its turn to write on a
		// connection that a dead path has filled up. Until the session has left the table,
		// all further packets from this source are dropped.
		_ = pc.Close()
	}()

	reached := true // whether the last packet got to the client
	for {
		data, put, from, err := pc.WaitReadFrom()
		if err != nil {
			if put != nil {
				put()
			}
			return
		}
		if reached {
			_ = pc.SetReadDeadline(time.Now().Add(udpTimeout))
		}

		fromUDPAddr, isUDPAddr := from.(*net.UDPAddr)
		if !isUDPAddr {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a [%T](%s) which isn't a *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", from, from, oAddrPort)
		} else if fromUDPAddr == nil {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a nil *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", oAddrPort)
		}

		fromAddrPort := fromUDPAddr.AddrPort()
		fromAddr := fromAddrPort.Addr().Unmap()

		// restore DestinationNAT
		fromAddr = sender.RestoreReadFrom(fromAddr).Unmap()

		fromAddrPort = netip.AddrPortFrom(fromAddr, fromAddrPort.Port())

		_, err = writeBack.WriteBack(data, net.UDPAddrFromAddrPort(fromAddrPort))
		if put != nil {
			put()
		}
		reached = err == nil
		// The interface towards the client may be down for a moment. A client that only
		// receives would never notice that its session is gone.
		if !reached && !N.IsPacketLost(err) {
			return
		}
	}
}

func closeAllLocalCoon(lAddr string) {
	natTable.RangeForLocalConn(lAddr, func(key string, value *net.UDPConn) bool {
		conn := value

		conn.Close()
		log.Debugln("Closing TProxy local conn... lAddr=%s rAddr=%s", lAddr, key)
		return true
	})
}

// releaseTimeout is how long an inbound may take for what had arrived when its outbound
// was closed.
var releaseTimeout = 30 * time.Second

func handleSocket(inbound net.Conn, outbound interface {
	net.Conn
	AfterClose(timeout time.Duration, f func()) (stop func())
}) {
	// The relay may be writing to a client that doesn't read anymore. That ends with the
	// connection of the client, but a stream in a shared one could stay like this for as
	// long as the client is there.
	stop := outbound.AfterClose(releaseTimeout, func() { _ = inbound.Close() })
	defer stop()
	N.Relay(inbound, outbound)
}
