package outbound

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/common/clock"
	"github.com/metacubex/mihomo/common/contextutils"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/log"
	ovpn "github.com/metacubex/mihomo/transport/openvpn"

	"golang.org/x/sync/semaphore"
)

type OpenVPN struct {
	*Base
	option *OpenVPNOption
	config *ovpn.ClientConfig

	tunDevice ipStack
	client    *ovpn.Client
	resolver  resolver.Resolver
	dns       []dns.NameServer

	runCtx    context.Context
	runCancel context.CancelFunc
	runLock   *semaphore.Weighted
	running   bool
}

type OpenVPNOption struct {
	BasicOption
	Name               string            `proxy:"name"`
	Server             string            `proxy:"server"`
	Port               int               `proxy:"port"`
	Proto              string            `proxy:"proto,omitempty"`
	Dev                string            `proxy:"dev,omitempty"`
	Cipher             string            `proxy:"cipher,omitempty"`
	DataCiphers        []string          `proxy:"data-ciphers,omitempty"`
	DataCipherFallback string            `proxy:"data-ciphers-fallback,omitempty"`
	Auth               string            `proxy:"auth,omitempty"`
	CompLZO            string            `proxy:"comp-lzo,omitempty"`
	CA                 string            `proxy:"ca"`
	Cert               string            `proxy:"cert,omitempty"`
	Key                string            `proxy:"key,omitempty"`
	TLSAuth            string            `proxy:"tls-auth,omitempty"`
	KeyDirection       string            `proxy:"key-direction,omitempty"`
	TLSCrypt           string            `proxy:"tls-crypt,omitempty"`
	TLSCryptV2         string            `proxy:"tls-crypt-v2,omitempty"`
	Username           string            `proxy:"username,omitempty"`
	Password           string            `proxy:"password,omitempty"`
	PeerInfo           map[string]string `proxy:"peer-info,omitempty"`
	Ping               int               `proxy:"ping,omitempty"`
	PingRestart        int               `proxy:"ping-restart,omitempty"`
	TranWindow         *int              `proxy:"tran-window,omitempty"`
	HandshakeTimeout   int               `proxy:"handshake-timeout,omitempty"`
	MTU                int               `proxy:"mtu,omitempty"`
	UDP                bool              `proxy:"udp,omitempty"`

	IPStack IPStackOption `proxy:"ip-stack,omitempty"`

	RemoteDnsResolve bool     `proxy:"remote-dns-resolve,omitempty"`
	Dns              []string `proxy:"dns,omitempty"`
}

func openVPNTransitionWindow(value *int) (time.Duration, bool, error) {
	if value == nil {
		return 0, false, nil
	}
	if *value < 0 {
		return 0, false, errors.New("openvpn tran-window must be non-negative")
	}
	if int64(*value) > int64((time.Duration(1<<63-1))/time.Second) {
		return 0, false, errors.New("openvpn tran-window is too large")
	}
	return time.Duration(*value) * time.Second, true, nil
}

func NewOpenVPN(option OpenVPNOption) (*OpenVPN, error) {
	if option.HandshakeTimeout < 0 {
		return nil, errors.New("openvpn handshake timeout must be non-negative")
	}
	transitionWindow, transitionWindowSet, err := openVPNTransitionWindow(option.TranWindow)
	if err != nil {
		return nil, err
	}
	option.IPStack.normalize()
	if err := option.IPStack.validate(); err != nil {
		return nil, err
	}
	cfg := &ovpn.ClientConfig{
		RemoteHost:          option.Server,
		RemotePort:          uint16(option.Port),
		Proto:               option.Proto,
		Dev:                 option.Dev,
		Cipher:              option.Cipher,
		DataCiphers:         option.DataCiphers,
		FallbackCipher:      option.DataCipherFallback,
		Auth:                option.Auth,
		CompLZO:             option.CompLZO,
		CA:                  []byte(option.CA),
		Cert:                []byte(option.Cert),
		Key:                 []byte(option.Key),
		TLSAuth:             []byte(option.TLSAuth),
		KeyDirection:        option.KeyDirection,
		TLSCrypt:            []byte(option.TLSCrypt),
		TLSCryptV2:          []byte(option.TLSCryptV2),
		Username:            option.Username,
		Password:            option.Password,
		PeerInfo:            option.PeerInfo,
		PingInterval:        time.Duration(option.Ping) * time.Second,
		PingRestart:         time.Duration(option.PingRestart) * time.Second,
		TransitionWindow:    transitionWindow,
		TransitionWindowSet: transitionWindowSet,
	}
	if err := cfg.Prepare(); err != nil {
		return nil, err
	}

	outbound := &OpenVPN{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         cfg.RemoteAddress(),
			Type:         C.OpenVPN,
			ProviderName: option.ProviderName,
			UDP:          true,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option:  &option,
		config:  cfg,
		runLock: semaphore.NewWeighted(1),
	}
	if option.RemoteDnsResolve && len(option.Dns) > 0 {
		nss, err := dns.ParseNameServer(option.Dns)
		if err != nil {
			return nil, err
		}
		outbound.dns = nss
	}
	outbound.dialer = option.NewDialer(outbound.DialOptions())
	outbound.runCtx, outbound.runCancel = context.WithCancel(context.Background())
	return outbound, nil
}

func (o *OpenVPN) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	tunDevice, r, err := o.run(ctx)
	if err != nil {
		return nil, err
	}
	var conn net.Conn
	if !metadata.Resolved() || r != nil {
		if r == nil {
			r = resolver.DefaultResolver
		}
		options := o.DialOptions()
		options = append(options, dialer.WithResolver(r))
		options = append(options, dialer.WithNetDialer(ipStackNetDialer{stack: tunDevice}))
		conn, err = dialer.NewDialer(options...).DialContext(ctx, "tcp", metadata.RemoteAddress())
	} else {
		conn, err = tunDevice.DialTCP(ctx, "tcp", netip.AddrPort{}, metadata.AddrPort())
	}
	if err != nil {
		return nil, err
	}
	if conn == nil {
		return nil, errors.New("conn is nil")
	}
	return NewConn(conn, o), nil
}

func (o *OpenVPN) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (_ C.PacketConn, err error) {
	var pc net.PacketConn
	tunDevice, r, err := o.run(ctx)
	if err != nil {
		return nil, err
	}
	if err = o.resolveUDP(ctx, metadata, r); err != nil {
		return nil, err
	}
	// The ipStack contract guarantees that a generic UDP wildcard supports both address families.
	pc, err = tunDevice.ListenUDP(ctx, "udp", netip.AddrPort{})
	if err != nil {
		return nil, err
	}
	if pc == nil {
		return nil, errors.New("packetConn is nil")
	}
	return NewPacketConn(pc, o), nil
}

func (o *OpenVPN) ResolveUDP(ctx context.Context, metadata *C.Metadata) error {
	_, r, err := o.run(ctx)
	if err != nil {
		return err
	}
	return o.resolveUDP(ctx, metadata, r)
}

func (o *OpenVPN) resolveUDP(ctx context.Context, metadata *C.Metadata, r resolver.Resolver) error {
	if (!metadata.Resolved() || r != nil) && metadata.Host != "" {
		if r == nil {
			r = resolver.DefaultResolver
		}
		ip, err := resolveIPWithResolver(ctx, metadata.Host, o.prefer, r)
		if err != nil {
			return fmt.Errorf("can't resolve ip: %w", err)
		}
		metadata.DstIP = ip
	}
	return nil
}

func (o *OpenVPN) ProxyInfo() C.ProxyInfo {
	info := o.Base.ProxyInfo()
	info.DialerProxy = o.option.DialerProxy
	return info
}

func (o *OpenVPN) IsL3Protocol(metadata *C.Metadata) bool {
	return true
}

// usable is about the adapter, it makes a new tunnel by itself when one ends.
func (o *OpenVPN) usable() bool { return o.runCtx.Err() == nil }

func (o *OpenVPN) Close() error {
	if o.runCancel != nil {
		o.runCancel()
	}
	_ = o.runLock.Acquire(context.Background(), 1)
	client := o.client
	tunDevice := o.tunDevice
	o.client = nil
	o.tunDevice = nil
	o.running = false
	o.runLock.Release(1)

	if client != nil {
		_ = client.Close()
	}
	if tunDevice != nil {
		return tunDevice.Close()
	}
	return nil
}

const (
	// openVPNHandshakeTimeout is longer than a request waits. The handshake takes about six
	// round trips, and more when packets are lost.
	openVPNHandshakeTimeout = 30 * time.Second
	// openVPNHandshakeSilence ends a handshake on a dead path early.
	openVPNHandshakeSilence = C.DefaultTCPTimeout
)

func (o *OpenVPN) run(ctx context.Context) (ipStack, resolver.Resolver, error) {
	runCtx, cancel := context.WithCancel(ctx)
	stop := contextutils.AfterFunc(o.runCtx, cancel)
	defer func() {
		stop()
		cancel()
	}()

	if err := o.runLock.Acquire(runCtx, 1); err != nil {
		return nil, nil, err
	}
	if o.running {
		defer o.runLock.Release(1)
		if o.tunDevice == nil {
			return nil, nil, net.ErrClosed
		}
		return o.tunDevice, o.resolver, nil
	}
	if o.runCtx.Err() != nil {
		defer o.runLock.Release(1)
		return nil, nil, o.runCtx.Err()
	}

	type runResult struct {
		tunDevice ipStack
		resolver  resolver.Resolver
		err       error
	}

	// The handshake goes on when the request that began it ends, for the next ones.
	resultCh := make(chan runResult, 1)
	go func() {
		defer o.runLock.Release(1)

		handshakeTimeout, silence := openVPNHandshakeTimeout, openVPNHandshakeSilence
		if o.option.HandshakeTimeout > 0 {
			handshakeTimeout, silence = time.Duration(o.option.HandshakeTimeout)*time.Second, 0
		}
		handshakeCtx, handshakeCancel := context.WithTimeout(o.runCtx, handshakeTimeout)
		defer handshakeCancel()

		tunDevice, r, err := o.startLocked(handshakeCtx, silence)
		if err != nil {
			log.Debugln("[OpenVPN](%s) %v", o.name, err)
		}
		resultCh <- runResult{tunDevice: tunDevice, resolver: r, err: err}
	}()

	select {
	case result := <-resultCh:
		return result.tunDevice, result.resolver, result.err
	case <-runCtx.Done():
		return nil, nil, runCtx.Err()
	}
}

// packetIOWatch ends a handshake when nothing arrives for a while.
type packetIOWatch struct {
	ovpn.PacketIO
	timeout time.Duration
	timer   *time.Timer
	done    atomic.Bool
}

func (w *packetIOWatch) ReadPacket() ([]byte, error) {
	packet, err := w.PacketIO.ReadPacket()
	if len(packet) > 0 && !w.done.Load() {
		w.timer.Reset(w.timeout)
	}
	return packet, err
}

func (w *packetIOWatch) stop() {
	w.done.Store(true)
	w.timer.Stop()
}

// startLocked gives up when the server is silent for that long, unless silence is zero.
func (o *OpenVPN) startLocked(handshakeCtx context.Context, silence time.Duration) (ipStack, resolver.Resolver, error) {
	connectCtx := handshakeCtx
	if silence > 0 {
		var cancel context.CancelFunc
		connectCtx, cancel = context.WithTimeout(handshakeCtx, silence)
		defer cancel()
	}
	packetIO, renewing, err := o.openPacketIO(connectCtx)
	if err != nil {
		return nil, nil, fmt.Errorf("connect OpenVPN server: %w", err)
	}
	if silence > 0 {
		var cancel context.CancelCauseFunc
		handshakeCtx, cancel = context.WithCancelCause(handshakeCtx)
		defer cancel(nil)
		watch := &packetIOWatch{PacketIO: packetIO, timeout: silence}
		watch.timer = time.AfterFunc(silence, func() {
			cancel(fmt.Errorf("no response for %s: %w", silence, os.ErrDeadlineExceeded))
		})
		defer watch.stop()
		packetIO = watch
	}
	client, err := ovpn.NewClient(o.config, packetIO)
	if err != nil {
		_ = packetIO.Close()
		return nil, nil, err
	}
	push, err := client.Handshake(handshakeCtx)
	if renewing != nil {
		renewing.noteAnswer(err == nil)
	}
	if err != nil {
		_ = client.Close()
		if cause := context.Cause(handshakeCtx); cause != nil {
			err = cause
		}
		return nil, nil, fmt.Errorf("make OpenVPN handshake: %w", err)
	}
	log.Debugln("[OpenVPN](%s) handshake complete: prefixes=%v routes=%v peer-id=%d dns=%v redirect=%t block-ipv6=%t", o.name, push.Prefixes, push.Routes, push.PeerID, push.DNS, push.Redirect, push.BlockIPv6)

	if renewing != nil && push.PeerID != ovpn.PeerIDUnset {
		renewing.enable()
	}

	mtu := o.option.MTU
	if mtu == 0 {
		mtu = 1500
	}
	tunDevice, err := newIPStack(o.option.IPStack, push.Prefixes, uint32(mtu))
	if err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("create OpenVPN stack device: %w", err)
	}
	if err := tunDevice.Start(); err != nil {
		_ = client.Close()
		_ = tunDevice.Close()
		return nil, nil, err
	}
	o.client = client
	o.tunDevice = tunDevice
	o.running = true
	if o.option.RemoteDnsResolve && len(o.dns) > 0 && o.resolver == nil {
		nss := append([]dns.NameServer(nil), o.dns...)
		for i := range nss {
			nss[i].ProxyAdapter = o
		}
		o.resolver = dns.NewResolver(dns.Config{
			Main: nss,
			IPv6: openVPNPrefixesHas6(push.Prefixes),
		})
	}
	// The server drops a client it does not hear from, without telling it, so
	// follow the keepalive it pushes unless the config sets its own.
	pingInterval, pingRestart := o.config.PingInterval, o.config.PingRestart
	if pingInterval == 0 {
		pingInterval = push.Ping
	}
	if pingRestart == 0 {
		pingRestart = push.PingRestart
	}
	silentRestart := openVPNSilentRestart
	if pingRestart > 0 {
		silentRestart = 0 // covered by that
		if o.config.PingRestart == 0 && push.Ping > 0 {
			// The server sends a ping as often as it asks for, so when several are
			// missing while packets wait for an answer, the tunnel is dead already.
			silentRestart = 2*push.Ping + 5*time.Second
		}
	}
	o.startPacketLoops(renewing, pingInterval, pingRestart, silentRestart)
	return o.tunDevice, o.resolver, nil
}

func openVPNPrefixesHas6(prefixes []netip.Prefix) bool {
	for _, prefix := range prefixes {
		if !prefix.Addr().Unmap().Is4() {
			return true
		}
	}
	return false
}

// openVPNMinDataSize is that of a TCP SYN in the tunnel, a ping is shorter.
const openVPNMinDataSize = 76

// openPacketIO also returns the UDP connection to enable when the server knows the client
// by a peer id, and not only by its address.
func (o *OpenVPN) openPacketIO(ctx context.Context) (ovpn.PacketIO, *renewingConn, error) {
	switch o.config.Proto {
	case ovpn.ProtoUDP:
		dial := func(ctx context.Context) (net.Conn, error) { return o.dialer.DialContext(ctx, "udp", o.addr) }
		conn, err := dial(ctx)
		if err != nil {
			return nil, nil, err
		}
		renewing := newRenewingConn(conn, openVPNMinDataSize, dial)
		if _, ok := conn.(syscall.Conn); ok {
			return ovpn.NewDatagramPacketIO(renewingSocketConn{renewing}), renewing, nil
		}
		return ovpn.NewDatagramPacketIO(renewing), renewing, nil
	case ovpn.ProtoTCP:
		conn, err := o.dialer.DialContext(dialer.WithPeerTimeout(ctx, muxPeerTimeout), "tcp", o.addr)
		if err != nil {
			return nil, nil, err
		}
		return ovpn.NewTCPPacketIO(conn), nil, nil
	default:
		return nil, nil, fmt.Errorf("unsupported openvpn proto %q", o.config.Proto)
	}
}

// openVPNSilentRestart is how long a server that asks for no ping-restart may stay
// silent while packets are sent to it. Without that limit nothing ever notices
// that a UDP tunnel died, and it stays unusable until the config is reloaded.
const openVPNSilentRestart = 120 * time.Second

// silenceWatch tells for how long sent packets are left without any answer.
type silenceWatch struct {
	waitingSince atomic.Int64 // when the first unanswered packet was sent, in unix nanoseconds
}

func (w *silenceWatch) sent(now time.Time, sinceReceive time.Duration) {
	if w.waitingSince.Load() <= now.Add(-sinceReceive).UnixNano() {
		w.waitingSince.Store(now.UnixNano())
	}
}

func (w *silenceWatch) silence(now time.Time, sinceReceive time.Duration) time.Duration {
	waitingSince := w.waitingSince.Load()
	if waitingSince <= now.Add(-sinceReceive).UnixNano() {
		return 0 // answered, or nothing was sent
	}
	return now.Sub(time.Unix(0, waitingSince))
}

func (o *OpenVPN) startPacketLoops(renewing *renewingConn, pingInterval, pingRestart, silentRestart time.Duration) {
	runCtx, runCancel := context.WithCancel(o.runCtx)
	client := o.client
	tunDevice := o.tunDevice
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			runCancel()
			_ = client.Close()
			_ = tunDevice.Close()
			_ = o.runLock.Acquire(context.Background(), 1)
			if o.client == client {
				o.client = nil
				o.tunDevice = nil
				o.running = false
			}
			o.runLock.Release(1)
		})
	}
	silent := func() {
		if renewing != nil { // the next handshake may use another address
			renewing.noteSilent()
		}
	}
	var watch silenceWatch
	go func() {
		defer stop()
		buf := make([]byte, 64*1024)
		bufs := [][]byte{buf}
		sizes := []int{0}
		for runCtx.Err() == nil {
			_, err := tunDevice.Read(bufs, sizes, 0)
			if err != nil {
				if runCtx.Err() == nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, os.ErrClosed) {
					log.Errorln("[OpenVPN](%s) error reading from stack device: %v", o.name, err)
				}
				return
			}
			if err := client.WriteIPPacket(runCtx, buf[:sizes[0]]); err != nil {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
					log.Warnln("[OpenVPN](%s) error writing packet to OpenVPN link: %v", o.name, err)
				}
				return
			}
			if silentRestart > 0 {
				watch.sent(clock.Now(), client.SinceReceive())
			}
		}
	}()

	go func() {
		defer stop()
		for runCtx.Err() == nil {
			packet, err := client.ReadIPPacket(runCtx)
			if err != nil {
				if runCtx.Err() == nil && (errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrClosed)) {
					log.Warnln("[OpenVPN](%s) OpenVPN link closed while reading packet: %v", o.name, err)
				} else if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, os.ErrClosed) {
					log.Warnln("[OpenVPN](%s) error reading packet from OpenVPN link: %v", o.name, err)
				}
				return
			}
			if _, err := tunDevice.Write([][]byte{packet}, 0); err != nil {
				if !errors.Is(err, net.ErrClosed) {
					log.Errorln("[OpenVPN](%s) error writing to stack device: %v", o.name, err)
				}
				return
			}
		}
	}()

	if pingInterval > 0 {
		go func() {
			defer stop()
			ticker := time.NewTicker(pingInterval)
			defer ticker.Stop()
			for runCtx.Err() == nil {
				select {
				case <-ticker.C:
					if sinceSend := client.SinceSend(); sinceSend >= pingInterval {
						if err := client.WritePing(runCtx); err != nil {
							if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
								log.Warnln("[OpenVPN](%s) error writing ping packet: %v", o.name, err)
							}
							return
						}
						log.Debugln("[OpenVPN](%s) sent ping packet after %s idle", o.name, sinceSend.Round(time.Second))
					}
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	if pingRestart > 0 {
		go func() {
			defer stop()
			timer := time.NewTimer(pingRestart)
			defer timer.Stop()
			for runCtx.Err() == nil {
				select {
				case <-timer.C:
					sinceReceive := client.SinceReceive()
					if sinceReceive >= pingRestart {
						log.Warnln(
							"[OpenVPN](%s) ping-restart timeout: no packet received for %s",
							o.name,
							sinceReceive.Round(time.Second),
						)
						silent()
						return
					}
					timer.Reset(pingRestart - sinceReceive)
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	if silentRestart > 0 {
		go func() {
			defer stop()
			ticker := time.NewTicker(silentRestart / 8)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if silence := watch.silence(clock.Now(), client.SinceReceive()); silence >= silentRestart {
						log.Warnln("[OpenVPN](%s) no answer from the server for %s, reconnect", o.name, silence.Round(time.Second))
						silent()
						return
					}
				case <-runCtx.Done():
					return
				}
			}
		}()
	}
}
