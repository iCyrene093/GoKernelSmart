//go:build !no_naive

package outbound

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"strconv"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/naiveproxy-go"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/uot"
)

// naiveMaxStreams is what hardly any server is below. The client doesn't tell that a stream
// waits for others to end, and some of those that ended may still count for the server.
const naiveMaxStreams = 90

type Naive struct {
	*Base
	client      *sharedClient[*naiveproxy.Client]
	dialerProxy string
	uotEnabled  bool
	uotVersion  uint8
}

type NaiveOption struct {
	BasicOption
	Name                string     `proxy:"name"`
	Server              string     `proxy:"server"`
	Port                int        `proxy:"port"`
	UserName            string     `proxy:"username,omitempty"`
	Password            string     `proxy:"password,omitempty"`
	Protocol            string     `proxy:"protocol,omitempty"`
	SNI                 string     `proxy:"sni,omitempty"`
	ECHOpts             ECHOptions `proxy:"ech-opts,omitempty"`
	InsecureConcurrency int        `proxy:"insecure-concurrency,omitempty"`
	ExtraHeaders        string     `proxy:"extra-headers,omitempty"`
	IdleTimeout         int        `proxy:"idle-timeout,omitempty"`
	TunnelTimeout       int        `proxy:"tunnel-timeout,omitempty"`
	CA                  string     `proxy:"ca,omitempty"`
	UDP                 bool       `proxy:"udp,omitempty"`
	UDPOverTCP          bool       `proxy:"udp-over-tcp,omitempty"`
	UDPOverTCPVersion   int        `proxy:"udp-over-tcp-version,omitempty"`
}

func NewNaive(option NaiveOption) (*Naive, error) {
	if option.InsecureConcurrency < 0 || option.InsecureConcurrency > math.MaxInt32 {
		return nil, errors.New("naive: invalid insecure-concurrency")
	}
	if option.IdleTimeout < 0 || option.IdleTimeout > math.MaxInt32 {
		return nil, errors.New("naive: invalid idle-timeout")
	}
	if option.TunnelTimeout < 0 || option.TunnelTimeout > math.MaxInt32 {
		return nil, errors.New("naive: invalid tunnel-timeout")
	}
	switch option.UDPOverTCPVersion {
	case uot.Version, uot.LegacyVersion:
	case 0:
		option.UDPOverTCPVersion = uot.LegacyVersion
	default:
		return nil, fmt.Errorf("naive: invalid udp-over-tcp-version: %d", option.UDPOverTCPVersion)
	}

	echConfig, err := option.ECHOpts.Parse()
	if err != nil {
		return nil, err
	}
	var roots []byte
	if option.CA != "" {
		roots = []byte(option.CA)
	}
	base := NewBase(BaseOption{
		Name:         option.Name,
		Addr:         net.JoinHostPort(option.Server, strconv.Itoa(option.Port)),
		Type:         C.Naive,
		ProviderName: option.ProviderName,
		UDP:          option.UDP && option.UDPOverTCP,
		TFO:          option.TFO,
		MPTCP:        option.MPTCP,
		Interface:    option.Interface,
		RoutingMark:  option.RoutingMark,
		Prefer:       option.IPVersion,
	})
	base.dialer = option.NewDialer(base.DialOptions())
	prefer := option.IPVersion
	cfg := naiveproxy.Config{
		Server:              option.Server,
		Port:                option.Port,
		Username:            option.UserName,
		Password:            option.Password,
		Protocol:            option.Protocol,
		ServerName:          option.SNI,
		InsecureConcurrency: option.InsecureConcurrency,
		ExtraHeaders:        option.ExtraHeaders,
		IdleTimeout:         time.Duration(option.IdleTimeout) * time.Second,
		TunnelTimeout:       time.Duration(option.TunnelTimeout) * time.Second,
		RootCAs:             roots,
		Resolve: func(ctx context.Context, host string) (netip.Addr, error) {
			return resolveIPWithResolver(ctx, host, prefer, resolver.ProxyServerHostResolver)
		},
	}
	if echConfig != nil {
		cfg.ResolveECH = echConfig.GetEncryptedClientHelloConfigList
	}
	tcpDialer := newServerDialer(base.dialer, option.Server, option.DialerProxy)
	client, err := newSharedClient(func(watch *pathWatch) (*naiveproxy.Client, error) {
		cfg := cfg
		switch cfg.Protocol {
		case "", "https":
			cfg.Dialer = peerTimeoutDialer{Dialer: tcpDialer, watch: watch}
		case "quic": // moves to a new path itself, but not to smaller packets
			var received atomic.Uint64
			cfg.Dialer = countingDialer{Dialer: base.dialer, received: &received}
			watch.watchBytes(received.Load)
		default: // http has a connection for each tunnel
			cfg.Dialer = tcpDialer
		}
		return naiveproxy.NewClient(cfg)
	}, (*naiveproxy.Client).Close)
	if err != nil {
		return nil, err
	}
	if option.Protocol != "http" {
		client.maxStreams = naiveMaxStreams
	}
	return &Naive{
		Base:        base,
		client:      client,
		dialerProxy: option.DialerProxy,
		uotEnabled:  option.UDPOverTCP,
		uotVersion:  uint8(option.UDPOverTCPVersion),
	}, nil
}

func (n *Naive) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	conn, err := n.client.Dial(ctx, func(client *naiveproxy.Client) (net.Conn, error) {
		return client.DialContext(ctx, "tcp", metadata.RemoteAddress())
	})
	if err != nil {
		return nil, err
	}
	return NewConn(conn, n), nil
}

func (n *Naive) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	if !n.SupportUOT() {
		return nil, C.ErrNotSupport
	}
	if err := n.ResolveUDP(ctx, metadata); err != nil {
		return nil, err
	}

	target := uot.RequestDestination(n.uotVersion)
	conn, err := n.client.DialForPackets(ctx, func(client *naiveproxy.Client) (net.Conn, error) {
		return client.DialContext(ctx, "tcp", target.String())
	})
	if err != nil {
		return nil, err
	}
	request := uot.Request{Destination: M.SocksaddrFrom(metadata.DstIP, metadata.DstPort)}
	if n.uotVersion == uot.LegacyVersion {
		return NewPacketConn(N.NewThreadSafePacketConn(uot.NewConn(conn, request)), n), nil
	}
	return NewPacketConn(N.NewThreadSafePacketConn(uot.NewLazyConn(conn, request)), n), nil
}

func (n *Naive) SupportUOT() bool {
	return n.uotEnabled
}

func (n *Naive) ProxyInfo() C.ProxyInfo {
	info := n.Base.ProxyInfo()
	info.DialerProxy = n.dialerProxy
	return info
}

func (n *Naive) Close() error { return n.client.Close() }

// countingDialer counts the bytes that all of its connections receive.
type countingDialer struct {
	C.Dialer
	received *atomic.Uint64
}

func (d countingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.Dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	conn = N.NewLenientConn(conn)
	if addrPort, err := netip.ParseAddrPort(address); err == nil {
		conn = N.NewAnswerConn(conn, watchAnswers(addrPort.Addr()))
	}
	return &countingConn{Conn: conn, received: d.received}, nil
}

// countingConn has no ReaderReplaceable: reads past it would not be counted.
type countingConn struct {
	net.Conn
	received *atomic.Uint64
}

func (c *countingConn) Upstream() any { return c.Conn }

func (c *countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.received.Add(uint64(n))
	}
	return n, err
}
