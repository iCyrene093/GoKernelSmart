package sing_hysteria2

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/sockopt"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/ech"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/inner"
	"github.com/metacubex/mihomo/listener/sing"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/ntp"
	"github.com/metacubex/mihomo/transport/tuic/common"
	webrtcobfs "github.com/metacubex/mihomo/transport/webrtc-obfs"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httputil"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/quicvarint"
	"github.com/metacubex/sing-quic/hysteria2"
	"github.com/metacubex/sing-quic/hysteria2/realm"
	E "github.com/metacubex/sing/common/exceptions"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/tls"
)

type Listener struct {
	closed       bool
	config       LC.Hysteria2Server
	udpListeners []net.PacketConn
	services     []*hysteria2.Service[string]
	realm        *realm.Server
	cancel       context.CancelFunc
}

func New(config LC.Hysteria2Server, lc C.InboundListenConfig, tunnel C.Tunnel, additions ...inbound.Addition) (*Listener, error) {
	var sl *Listener
	var err error
	if len(additions) == 0 {
		additions = []inbound.Addition{
			inbound.WithInName("DEFAULT-HYSTERIA2"),
			inbound.WithSpecialRules(""),
		}
	}

	h, err := sing.NewListenerHandler(sing.ListenerConfig{
		Tunnel:    tunnel,
		Type:      C.HYSTERIA2,
		Additions: additions,
		MuxOption: config.MuxOption,
	})
	if err != nil {
		return nil, err
	}

	sl = &Listener{config: config}

	tlsConfig := &tls.Config{
		Time:       ntp.Now,
		MinVersion: tls.VersionTLS13,
	}
	certLoader, err := ca.NewTLSKeyPairLoader(config.Certificate, config.PrivateKey)
	if err != nil {
		return nil, err
	}
	tlsConfig.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return certLoader()
	}
	tlsConfig.ClientAuth = ca.ClientAuthTypeFromString(config.ClientAuthType)
	if len(config.ClientAuthCert) > 0 {
		if tlsConfig.ClientAuth == tls.NoClientCert {
			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	if tlsConfig.ClientAuth == tls.VerifyClientCertIfGiven || tlsConfig.ClientAuth == tls.RequireAndVerifyClientCert {
		pool, err := ca.LoadCertificates(config.ClientAuthCert)
		if err != nil {
			return nil, err
		}
		tlsConfig.ClientCAs = pool
	}

	if config.EchKey != "" {
		err = ech.LoadECHKey(config.EchKey, tlsConfig)
		if err != nil {
			return nil, err
		}
	}
	if len(config.ALPN) > 0 {
		tlsConfig.NextProtos = config.ALPN
	} else {
		tlsConfig.NextProtos = []string{"h3"}
	}

	var salamanderPassword string
	var geckoPassword string
	var geckoMinPacketSize, geckoMaxPacketSize int
	var webrtcSecret string
	if len(config.Obfs) > 0 {
		if config.ObfsPassword == "" {
			return nil, errors.New("missing obfs password")
		}
		switch config.Obfs {
		case hysteria2.ObfsTypeSalamander:
			salamanderPassword = config.ObfsPassword
		case hysteria2.ObfsTypeGecko:
			geckoPassword = config.ObfsPassword
			geckoMinPacketSize = config.ObfsMinPacketSize
			geckoMaxPacketSize = config.ObfsMaxPacketSize
		case "webrtc":
			webrtcSecret = webrtcobfs.DeriveSTUNSecret(config.ObfsPassword)
		default:
			return nil, fmt.Errorf("unknown obfs type: %s", config.Obfs)
		}
	}
	var masqueradeHandler http.Handler
	if config.Masquerade != "" {
		masqueradeURL, err := url.Parse(config.Masquerade)
		if err != nil {
			return nil, E.Cause(err, "parse masquerade URL")
		}
		switch masqueradeURL.Scheme {
		case "file":
			masqueradeHandler = http.FileServer(http.Dir(masqueradeURL.Path))
		case "http", "https":
			masqueradeHandler = &httputil.ReverseProxy{
				Rewrite: func(r *httputil.ProxyRequest) {
					r.SetURL(masqueradeURL)
					r.Out.Host = r.In.Host
				},
				ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
					w.WriteHeader(http.StatusBadGateway)
				},
				Transport: &http.Transport{
					// fellow hysteria2's code skip verify
					TLSClientConfig: &tls.Config{
						InsecureSkipVerify: true,
					},
					// from http.DefaultTransport
					ForceAttemptHTTP2:     true,
					MaxIdleConns:          100,
					IdleConnTimeout:       90 * time.Second,
					TLSHandshakeTimeout:   10 * time.Second,
					ExpectContinueTimeout: 1 * time.Second,
					DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
						return inner.HandleTcp(tunnel, address, "")
					},
				},
			}
		default:
			return nil, E.New("unknown masquerade URL scheme: ", masqueradeURL.Scheme)
		}
	}
	var realmOptions *realm.Options
	var realmControl *realmTransport
	if config.RealmOpts.Enable {
		httpTLSClientConfig, err := ca.GetTLSConfig(ca.Option{
			TLSConfig: &tls.Config{
				ServerName:         config.RealmOpts.SNI,
				InsecureSkipVerify: config.RealmOpts.SkipCertVerify,
				NextProtos:         config.RealmOpts.ALPN,
			},
			Fingerprint:    config.RealmOpts.Fingerprint,
			NameCertVerify: config.RealmOpts.NameCertVerify,
			Certificate:    config.RealmOpts.Certificate,
			PrivateKey:     config.RealmOpts.PrivateKey,
		})
		if err != nil {
			return nil, err
		}
		realmControl = newRealmTransport(&http.Transport{
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				return inner.HandleTcp(tunnel, address, config.RealmOpts.Proxy)
			},
			TLSClientConfig: httpTLSClientConfig,
			// from http.DefaultTransport
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			// the heartbeats have no timeout of their own: without these a
			// connection that died silently holds them, and the realm is gone
			ResponseHeaderTimeout: 5 * time.Second,
			HTTP2: &http.HTTP2Config{
				SendPingTimeout: 15 * time.Second,
				PingTimeout:     15 * time.Second,
			},
		})
		realmOptions = &realm.Options{
			ServerURL:   config.RealmOpts.ServerURL,
			Token:       config.RealmOpts.Token,
			RealmID:     config.RealmOpts.RealmID,
			STUNServers: config.RealmOpts.STUNServers,
			HTTPClient:  &http.Client{Transport: realmControl},
			Resolver: func(ctx context.Context, host string, ipv4, ipv6 bool) ([]netip.Addr, error) {
				if ipv4 && !ipv6 {
					return resolver.LookupIPv4WithResolver(ctx, host, resolver.ProxyServerHostResolver)
				} else if ipv6 && !ipv4 {
					return resolver.LookupIPv6WithResolver(ctx, host, resolver.ProxyServerHostResolver)
				}
				return resolver.LookupIPWithResolver(ctx, host, resolver.ProxyServerHostResolver)
			},
			Logger: log.SingLogger,
		}
	}

	if config.UdpMTU == 0 {
		// "1200" from quic-go's MaxDatagramSize
		// "-3" from quic-go's DatagramFrame.MaxDataLen
		config.UdpMTU = 1200 - 3
	}

	// quic-go panics on a window out of range
	if config.InitialStreamReceiveWindow > quicvarint.Max || config.InitialConnectionReceiveWindow > quicvarint.Max {
		return nil, errors.New("initial receive window is too large")
	}
	quicConfig := &quic.Config{
		InitialStreamReceiveWindow:     config.InitialStreamReceiveWindow,
		MaxStreamReceiveWindow:         config.MaxStreamReceiveWindow,
		InitialConnectionReceiveWindow: config.InitialConnectionReceiveWindow,
		MaxConnectionReceiveWindow:     config.MaxConnectionReceiveWindow,
	}

	service, err := hysteria2.NewService[string](hysteria2.ServiceOptions{
		Context:               context.Background(),
		Logger:                log.SingLogger,
		SendBPS:               utils.StringToBps(config.Up),
		ReceiveBPS:            utils.StringToBps(config.Down),
		SalamanderPassword:    salamanderPassword,
		GeckoPassword:         geckoPassword,
		GeckoMinPacketSize:    geckoMinPacketSize,
		GeckoMaxPacketSize:    geckoMaxPacketSize,
		TLSConfig:             tlsConfig,
		QUICConfig:            quicConfig,
		IgnoreClientBandwidth: config.IgnoreClientBandwidth,
		UDPTimeout:            sing.UDPTimeout,
		Handler:               streamHandler{h},
		MasqueradeHandler:     masqueradeHandler,
		UdpMTU:                config.UdpMTU,
		SetBBRCongestion: func(quicConn *quic.Conn) {
			common.SetCongestionController(quicConn, "bbr", config.CWND, config.BBRProfile)
		},
	})
	if err != nil {
		return nil, err
	}

	userNameList := make([]string, 0, len(config.Users))
	userPasswordList := make([]string, 0, len(config.Users))
	for name, password := range config.Users {
		userNameList = append(userNameList, name)
		userPasswordList = append(userPasswordList, password)
	}
	service.UpdateUsers(userNameList, userPasswordList)
	for i, addr := range strings.Split(config.Listen, ",") {
		addr := addr
		_service := *service
		service := &_service // make a copy

		ul, err := lc.ListenPacket(context.Background(), "udp", addr)
		if err != nil {
			_ = sl.Close()
			return nil, err
		}

		if err := sockopt.UDPReuseaddr(ul); err != nil {
			log.Warnln("Failed to Reuse UDP Address: %s", err)
		}

		sl.udpListeners = append(sl.udpListeners, ul)
		sl.services = append(sl.services, service)

		if realmOptions != nil && i == 0 { // a realm is the place of one socket
			ul, err = sl.startRealm(ul, realmOptions, realmControl)
			if err != nil {
				_ = sl.Close()
				return nil, err
			}
		} else {
			ul = N.NewLenientPacketConn(ul)
		}
		if webrtcSecret != "" {
			ul = webrtcobfs.WrapServerPacketConnWithConfig(ul, webrtcobfs.ServerConfig{
				Strict:      true,
				STUNSecrets: []string{webrtcSecret},
			})
		}

		go func() {
			_ = service.Start(ul)
		}()
	}

	return sl, nil
}

type streamHandler struct {
	*sing.ListenerHandler
}

func (h streamHandler) NewConnection(ctx context.Context, conn net.Conn, metadata M.Metadata) error {
	return h.ListenerHandler.NewConnection(ctx, &streamConn{N.NewExtendedConn(conn)}, metadata)
}

// streamConn ends a blocked Write on Close. The stream leaves it blocked, even after
// its connection is gone, for example when a client stopped to read a download.
type streamConn struct {
	N.ExtendedConn
}

func (c *streamConn) Close() error {
	err := c.ExtendedConn.Close()
	_ = c.ExtendedConn.SetWriteDeadline(time.Now())
	return err
}

func (c *streamConn) Upstream() any           { return c.ExtendedConn }
func (c *streamConn) ReaderReplaceable() bool { return true }
func (c *streamConn) WriterReplaceable() bool { return true }

func (l *Listener) Close() error {
	l.closed = true
	removeRealmListener(l)
	if l.cancel != nil {
		l.cancel()
	}
	var retErr error
	if l.realm != nil {
		retErr = l.realm.Close()
	}
	for _, service := range l.services {
		err := service.Close()
		if err != nil {
			retErr = err
		}
	}
	for _, lis := range l.udpListeners {
		err := lis.Close()
		if err != nil {
			retErr = err
		}
	}
	return retErr
}

func (l *Listener) Config() string {
	return l.config.String()
}

func (l *Listener) AddrList() (addrList []net.Addr) {
	for _, lis := range l.udpListeners {
		addrList = append(addrList, lis.LocalAddr())
	}
	return
}
