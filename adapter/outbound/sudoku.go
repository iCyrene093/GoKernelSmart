package outbound

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/socks5"
	"github.com/metacubex/mihomo/transport/sudoku"
	"github.com/metacubex/mihomo/transport/sudoku/obfs/httpmask"
	"github.com/metacubex/mihomo/transport/sudoku/tsudoku"
	"github.com/metacubex/mihomo/transport/sudoku/tsudoku/httpht"
	"github.com/metacubex/mihomo/transport/sudoku/tsudoku/session"
	codec "github.com/metacubex/mihomo/transport/sudoku/tsudoku/sudoku"

	"github.com/metacubex/tls"
)

type Sudoku struct {
	*Base
	option   *SudokuOption
	baseConf sudoku.ProtocolConfig

	muxDialer *sharedClient[*sudoku.MultiplexDialer]

	httpMaskMu     sync.Mutex
	httpMaskClient *httpmask.TunnelClient
	httpMaskKey    string

	// sudoku v2, with server-key
	client     *sharedClient[*sudokuV2Client] // for the sessions over TCP
	quicClient *sharedClient[*sudokuV2Client] // for native UDP
	tcpQUIC    bool                           // TCP over native UDP
	udpQUIC    bool                           // UDP over native UDP
}

type SudokuOption struct {
	BasicOption
	Name               string                 `proxy:"name"`
	Server             string                 `proxy:"server"`
	Port               int                    `proxy:"port"`
	Key                string                 `proxy:"key"`
	AEADMethod         string                 `proxy:"aead-method,omitempty"`
	PaddingRate        float64                `proxy:"padding-rate,omitempty"` // in [0, 1]
	TableType          string                 `proxy:"table-type,omitempty"`   // "prefer_ascii", "prefer_entropy", or directional "up_ascii_down_entropy"/"up_entropy_down_ascii"
	EnablePureDownlink *bool                  `proxy:"enable-pure-downlink,omitempty"`
	HTTPMask           *bool                  `proxy:"http-mask,omitempty"`
	HTTPMaskMode       string                 `proxy:"http-mask-mode,omitempty"`      // "legacy" (default), "stream", "poll", "auto", "ws"
	HTTPMaskTLS        bool                   `proxy:"http-mask-tls,omitempty"`       // only for http-mask-mode stream/poll/auto
	HTTPMaskHost       string                 `proxy:"http-mask-host,omitempty"`      // optional Host/SNI override (domain or domain:port)
	PathRoot           string                 `proxy:"path-root,omitempty"`           // optional first-level path prefix for HTTP tunnel endpoints
	Multiplex          string                 `proxy:"multiplex,omitempty"`           // "off" (default), "auto" (HTTP reuse), "on" (session mux over raw TCP or HTTPMask)
	HTTPMaskMultiplex  string                 `proxy:"http-mask-multiplex,omitempty"` // legacy flat alias for multiplex
	HTTPMaskOptions    *SudokuHTTPMaskOptions `proxy:"httpmask,omitempty"`
	CustomTable        string                 `proxy:"custom-table,omitempty"`  // optional custom byte layout, e.g. xpxvvpvv
	CustomTables       []string               `proxy:"custom-tables,omitempty"` // optional table rotation patterns, overrides custom-table when non-empty

	// sudoku v2, selected by server-key: key is then the user's private key.
	ServerKey string `proxy:"server-key,omitempty"` // the server's public key
	UDPMode   string `proxy:"udp-mode,omitempty"`   // "on" (default), "off" or "force"
	Conns     int    `proxy:"conns,omitempty"`      // sessions in the pool, default 2
}

// SudokuHTTPMaskOptions carries the session over HTTP. Version 1 uses it
// unless disabled; version 2 only when it is given and not disabled, and
// takes disable, tls and host only.
type SudokuHTTPMaskOptions struct {
	Disable   bool   `proxy:"disable,omitempty"`
	Mode      string `proxy:"mode,omitempty"`
	TLS       bool   `proxy:"tls,omitempty"`
	Host      string `proxy:"host,omitempty"`
	PathRoot  string `proxy:"path-root,omitempty"`
	Multiplex string `proxy:"multiplex,omitempty"`
}

// DialContext implements C.ProxyAdapter
func (s *Sudoku) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	if s.client != nil {
		return s.dialV2(ctx, metadata)
	}
	cfg, err := s.buildConfig(metadata)
	if err != nil {
		return nil, err
	}

	if cfg.SessionMuxEnabled() {
		stream, muxErr := s.dialMultiplex(ctx, cfg.TargetAddress)
		if muxErr == nil {
			return NewConn(stream, s), nil
		}
		return nil, muxErr
	}

	c, err := s.dialAndHandshake(ctx, cfg, nil)
	if err != nil {
		return nil, err
	}
	defer func(c net.Conn) {
		safeConnClose(c, err)
	}(c)

	addrBuf, err := sudoku.EncodeAddress(cfg.TargetAddress)
	if err != nil {
		return nil, fmt.Errorf("encode target address failed: %w", err)
	}

	if err = sudoku.WriteKIPMessage(c, sudoku.KIPTypeOpenTCP, addrBuf); err != nil {
		return nil, fmt.Errorf("send target address failed: %w", err)
	}

	return NewConn(c, s), nil
}

// ListenPacketContext implements C.ProxyAdapter
func (s *Sudoku) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	if err := s.ResolveUDP(ctx, metadata); err != nil {
		return nil, err
	}
	if s.client != nil {
		return s.listenPacketV2(ctx)
	}

	cfg, err := s.buildConfig(metadata)
	if err != nil {
		return nil, err
	}

	c, err := s.dialAndHandshake(ctx, cfg, nil)
	if err != nil {
		return nil, err
	}

	if err = sudoku.WriteKIPMessage(c, sudoku.KIPTypeStartUoT, nil); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("start uot failed: %w", err)
	}

	return NewPacketConn(N.NewThreadSafePacketConn(sudoku.NewUoTPacketConn(c)), s), nil
}

// SupportUOT implements C.ProxyAdapter
func (s *Sudoku) SupportUOT() bool {
	return true
}

// ProxyInfo implements C.ProxyAdapter
func (s *Sudoku) ProxyInfo() C.ProxyInfo {
	info := s.Base.ProxyInfo()
	info.DialerProxy = s.option.DialerProxy
	return info
}

func (s *Sudoku) buildConfig(metadata *C.Metadata) (*sudoku.ProtocolConfig, error) {
	if metadata == nil || metadata.DstPort == 0 || !metadata.Valid() {
		return nil, fmt.Errorf("invalid metadata for sudoku outbound")
	}

	cfg := s.baseConf
	cfg.TargetAddress = metadata.RemoteAddress()

	if err := cfg.ValidateClient(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func NewSudoku(option SudokuOption) (*Sudoku, error) {
	if option.Server == "" {
		return nil, fmt.Errorf("server is required")
	}
	if option.Port <= 0 || option.Port > 65535 {
		return nil, fmt.Errorf("invalid port: %d", option.Port)
	}
	if option.Key == "" {
		return nil, fmt.Errorf("key is required")
	}
	if option.ServerKey != "" {
		return newSudokuV2(option)
	}
	if option.UDPMode != "" || option.Conns != 0 {
		return nil, errors.New("udp-mode and conns are for sudoku v2, which takes server-key")
	}

	defaultConf := sudoku.DefaultConfig()
	tableType, err := sudoku.NormalizeTableType(option.TableType)
	if err != nil {
		return nil, err
	}
	paddingRate := option.PaddingRate
	if paddingRate < 0 || paddingRate > 1 {
		return nil, fmt.Errorf("padding-rate %v is outside [0, 1]", paddingRate)
	}
	enablePureDownlink := sudoku.DerefBool(option.EnablePureDownlink, defaultConf.EnablePureDownlink)

	disableHTTPMask := defaultConf.DisableHTTPMask
	if option.HTTPMask != nil {
		disableHTTPMask = !*option.HTTPMask
	}
	httpMaskMode := defaultConf.HTTPMaskMode
	if option.HTTPMaskMode != "" {
		httpMaskMode = option.HTTPMaskMode
	}
	httpMaskTLS := option.HTTPMaskTLS
	httpMaskHost := option.HTTPMaskHost
	pathRoot := strings.TrimSpace(option.PathRoot)
	multiplex := defaultConf.Multiplex
	if mode := strings.TrimSpace(option.Multiplex); mode != "" {
		multiplex = mode
	}
	if mode := strings.TrimSpace(option.HTTPMaskMultiplex); mode != "" {
		multiplex = mode
	}

	if hm := option.HTTPMaskOptions; hm != nil {
		disableHTTPMask = hm.Disable
		if hm.Mode != "" {
			httpMaskMode = hm.Mode
		}
		httpMaskTLS = hm.TLS
		httpMaskHost = hm.Host
		if pr := strings.TrimSpace(hm.PathRoot); pr != "" {
			pathRoot = pr
		}
		if mux := strings.TrimSpace(hm.Multiplex); mux != "" {
			multiplex = mux
		}
	}

	baseConf := sudoku.ProtocolConfig{
		ServerAddress:           net.JoinHostPort(option.Server, strconv.Itoa(option.Port)),
		Key:                     option.Key,
		AEADMethod:              defaultConf.AEADMethod,
		PaddingRate:             paddingRate,
		EnablePureDownlink:      enablePureDownlink,
		HandshakeTimeoutSeconds: defaultConf.HandshakeTimeoutSeconds,
		DisableHTTPMask:         disableHTTPMask,
		HTTPMaskMode:            httpMaskMode,
		HTTPMaskTLSEnabled:      httpMaskTLS,
		HTTPMaskHost:            httpMaskHost,
		HTTPMaskPathRoot:        pathRoot,
		Multiplex:               multiplex,
	}
	tables, err := sudoku.NewClientTablesWithCustomPatterns(sudoku.ClientAEADSeed(option.Key), tableType, option.CustomTable, option.CustomTables)
	if err != nil {
		return nil, fmt.Errorf("build table(s) failed: %w", err)
	}
	if len(tables) == 1 {
		baseConf.Table = tables[0]
	} else {
		baseConf.Tables = tables
	}
	if option.AEADMethod != "" {
		baseConf.AEADMethod = option.AEADMethod
	}
	if err := baseConf.Validate(); err != nil {
		return nil, err
	}

	outbound := &Sudoku{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         baseConf.ServerAddress,
			Type:         C.Sudoku,
			ProviderName: option.ProviderName,
			UDP:          true,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option:   &option,
		baseConf: baseConf,
	}
	outbound.dialer = option.NewDialer(outbound.DialOptions())
	if baseConf.SessionMuxEnabled() {
		outbound.muxDialer, err = newSharedClient(func(watch *pathWatch) (*sudoku.MultiplexDialer, error) {
			return sudoku.NewMultiplexDialer(func(ctx context.Context) (net.Conn, error) {
				cfg := outbound.baseConf
				var socket net.Conn // nil with a tunnel over HTTP, which has several
				c, err := outbound.dialAndHandshake(dialer.WithPeerTimeout(ctx, sharedPeerTimeout), &cfg, func(conn net.Conn) { socket = conn })
				if err != nil {
					return nil, err
				}
				// Not the TCP connections: with a tunnel over HTTP, those of the
				// uploads may be fine while the one of the download is dead.
				return watch.watchConnOver(c, socket), nil
			})
		}, (*sudoku.MultiplexDialer).Close)
		if err != nil {
			return nil, err
		}
	}
	return outbound, nil
}

func (s *Sudoku) Close() error {
	if s.client != nil {
		_ = s.client.Close()
	}
	if s.quicClient != nil {
		_ = s.quicClient.Close()
	}
	if s.muxDialer != nil {
		_ = s.muxDialer.Close()
	}
	s.resetHTTPMaskClient()
	return s.Base.Close()
}

func httpTunnelModeEnabled(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "stream", "poll", "auto", "ws":
		return true
	default:
		return false
	}
}

// dialAndHandshake calls dialed, if not nil, with the TCP connection when everything goes over it.
func (s *Sudoku) dialAndHandshake(ctx context.Context, cfg *sudoku.ProtocolConfig, dialed func(net.Conn)) (_ net.Conn, err error) {
	if cfg == nil {
		return nil, fmt.Errorf("config is required")
	}

	handshakeCfg := *cfg
	if !handshakeCfg.DisableHTTPMask && httpTunnelModeEnabled(handshakeCfg.HTTPMaskMode) {
		handshakeCfg.DisableHTTPMask = true
	}

	upgrade := func(raw net.Conn) (net.Conn, error) {
		return sudoku.ClientHandshake(raw, &handshakeCfg)
	}

	var (
		c             net.Conn
		handshakeDone bool
	)
	if !cfg.DisableHTTPMask && httpTunnelModeEnabled(cfg.HTTPMaskMode) {
		muxMode := cfg.MultiplexMode()
		if muxMode == "auto" && strings.ToLower(strings.TrimSpace(cfg.HTTPMaskMode)) != "ws" {
			if client, cerr := s.getOrCreateHTTPMaskClient(cfg); cerr == nil && client != nil {
				c, err = client.DialTunnel(ctx, httpmask.TunnelDialOptions{
					Mode:         cfg.HTTPMaskMode,
					TLSEnabled:   cfg.HTTPMaskTLSEnabled,
					HostOverride: cfg.HTTPMaskHost,
					PathRoot:     cfg.HTTPMaskPathRoot,
					AuthKey:      sudoku.ClientAEADSeed(cfg.Key),
					Upgrade:      upgrade,
					DialContext:  s.dialer.DialContext,
				})
				if err != nil {
					s.resetHTTPMaskClient()
				}
			}
		}
		if c == nil && err == nil {
			c, err = sudoku.DialHTTPMaskTunnel(ctx, cfg.ServerAddress, cfg, s.dialer.DialContext, upgrade)
		}
		if err == nil && c != nil {
			handshakeDone = true
		}
	}
	if c == nil && err == nil {
		c, err = s.dialer.DialContext(ctx, "tcp", s.addr)
		if err == nil && dialed != nil {
			dialed(c)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("%s connect error: %w", s.addr, err)
	}

	defer func(c net.Conn) {
		safeConnClose(c, err)
	}(c)

	if ctx.Done() != nil {
		done := N.SetupContextForConn(ctx, c)
		defer done(&err)
	}

	if !handshakeDone {
		c, err = sudoku.ClientHandshake(c, &handshakeCfg)
		if err != nil {
			return nil, err
		}
	}

	return c, nil
}

func (s *Sudoku) dialMultiplex(ctx context.Context, targetAddress string) (net.Conn, error) {
	if s == nil || s.muxDialer == nil {
		return nil, fmt.Errorf("multiplex dialer is unavailable")
	}
	return s.muxDialer.Dial(ctx, func(client *sudoku.MultiplexDialer) (net.Conn, error) {
		return client.Dial(ctx, targetAddress)
	})
}

func (s *Sudoku) resetHTTPMaskClient() {
	s.httpMaskMu.Lock()
	defer s.httpMaskMu.Unlock()
	if s.httpMaskClient != nil {
		// A failed session must not tear down the shared transport used by
		// concurrent sessions. Close only idle connections here; the adapter's
		// final Close owns the permanent client shutdown.
		s.httpMaskClient.CloseIdleConnections()
		s.httpMaskClient = nil
		s.httpMaskKey = ""
	}
}

func (s *Sudoku) getOrCreateHTTPMaskClient(cfg *sudoku.ProtocolConfig) (*httpmask.TunnelClient, error) {
	if s == nil || cfg == nil {
		return nil, fmt.Errorf("nil adapter or config")
	}

	key := cfg.ServerAddress + "|" + strconv.FormatBool(cfg.HTTPMaskTLSEnabled) + "|" + strings.TrimSpace(cfg.HTTPMaskHost)

	s.httpMaskMu.Lock()
	if s.httpMaskClient != nil && s.httpMaskKey == key {
		client := s.httpMaskClient
		s.httpMaskMu.Unlock()
		return client, nil
	}
	s.httpMaskMu.Unlock()

	client, err := httpmask.NewTunnelClient(cfg.ServerAddress, httpmask.TunnelClientOptions{
		TLSEnabled:   cfg.HTTPMaskTLSEnabled,
		HostOverride: cfg.HTTPMaskHost,
		DialContext:  s.dialer.DialContext,
		MaxIdleConns: 32,
	})
	if err != nil {
		return nil, err
	}

	s.httpMaskMu.Lock()
	defer s.httpMaskMu.Unlock()
	if s.httpMaskClient != nil && s.httpMaskKey == key {
		client.CloseIdleConnections()
		return s.httpMaskClient, nil
	}
	if s.httpMaskClient != nil {
		s.httpMaskClient.CloseIdleConnections()
	}
	s.httpMaskClient = client
	s.httpMaskKey = key
	return client, nil
}

func (s *Sudoku) dialV2(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	addr := socks5.ParseAddr(metadata.RemoteAddress())
	if addr == nil {
		return nil, fmt.Errorf("invalid target address %s", metadata.RemoteAddress())
	}
	var c net.Conn
	if s.tcpQUIC {
		c, err = s.quicClient.Dial(ctx, func(client *sudokuV2Client) (net.Conn, error) { return client.DialQUICTCP(ctx, addr) })
	} else {
		c, err = s.client.Dial(ctx, func(client *sudokuV2Client) (net.Conn, error) { return client.DialTCP(ctx, addr) })
	}
	if err != nil {
		return nil, fmt.Errorf("%s connect error: %w", s.addr, err)
	}
	return NewConn(c, s), nil
}

func (s *Sudoku) listenPacketV2(ctx context.Context) (_ C.PacketConn, err error) {
	var pc net.PacketConn
	if s.udpQUIC {
		pc, err = s.quicClient.ListenPacket(ctx, func(client *sudokuV2Client) (net.PacketConn, error) {
			d, err := client.ListenQUICUDP(ctx)
			if err != nil {
				return nil, err
			}
			return tsudoku.NewPacketConn(d), nil
		})
	} else {
		pc, err = s.client.ListenPacket(ctx, func(client *sudokuV2Client) (net.PacketConn, error) {
			d, err := client.ListenUDP(ctx)
			if err != nil {
				return nil, err
			}
			return tsudoku.NewPacketConn(d), nil
		})
	}
	if err != nil {
		return nil, fmt.Errorf("%s connect error: %w", s.addr, err)
	}
	return NewPacketConn(pc, s), nil
}

type sudokuV2Client struct {
	*tsudoku.Client
	http *httpht.Dialer // carries the sessions, if not nil
}

func (c *sudokuV2Client) Close() error {
	err := c.Client.Close()
	if c.http != nil {
		_ = c.http.Close()
	}
	return err
}

// listenPacket returns a socket for UDP to the server, and its address.
func (s *Sudoku) listenPacket(ctx context.Context) (net.PacketConn, net.Addr, error) {
	addr, err := resolveUDPAddr(ctx, "udp", s.addr, s.prefer)
	if err != nil {
		return nil, nil, err
	}
	pc, err := quicDialer{s.dialer}.ListenPacket(ctx, "udp", "", addr.AddrPort())
	if err != nil {
		return nil, nil, err
	}
	return pc, addr, nil
}

func newSudokuV2(option SudokuOption) (*Sudoku, error) {
	if option.PaddingRate < 0 || option.PaddingRate > 1 {
		return nil, fmt.Errorf("padding-rate %v is outside [0, 1]", option.PaddingRate)
	}
	udpMode := option.UDPMode
	switch udpMode {
	case "":
		udpMode = "on"
	case "on", "off", "force":
	default:
		return nil, fmt.Errorf(`udp-mode: %q: "on", "off" or "force"`, udpMode)
	}
	hs, err := session.NewClient(option.ServerKey, option.Key, option.PaddingRate)
	if err != nil {
		return nil, fmt.Errorf("server-key or key: %w", err)
	}
	switch strings.ToLower(strings.TrimSpace(option.TableType)) {
	case "", "ascii", "prefer_ascii":
	case "entropy", "prefer_entropy":
		hs.Layout = codec.LowEntropy
	default:
		return nil, fmt.Errorf("table-type %q: sudoku v2 takes prefer_ascii or prefer_entropy", option.TableType)
	}
	conns := option.Conns
	if conns <= 0 {
		conns = 2
	}

	addr := net.JoinHostPort(option.Server, strconv.Itoa(option.Port))
	outbound := &Sudoku{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         addr,
			Type:         C.Sudoku,
			ProviderName: option.ProviderName,
			UDP:          true,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option: &option,
	}
	outbound.dialer = option.NewDialer(outbound.DialOptions())

	dial := func(ctx context.Context) (net.Conn, error) {
		c, err := outbound.dialer.DialContext(ctx, "tcp", outbound.addr)
		if err != nil {
			return nil, err
		}
		N.LimitUnsent(c)
		return c, nil
	}
	newHTTP := func() *httpht.Dialer { return nil }
	if hm := option.HTTPMaskOptions; hm != nil && !hm.Disable {
		// UDP goes over the session too, as UDP over TCP; with udp-mode
		// force, the session goes over HTTP/3. Connections go to the
		// server whatever the host, which is only the Host and SNI.
		if hm.Mode != "" || hm.PathRoot != "" || hm.Multiplex != "" {
			return nil, errors.New("httpmask: mode, path-root and multiplex are for sudoku version 1")
		}
		if strings.Contains(hm.Host, "/") {
			return nil, fmt.Errorf("httpmask: host %q is not a domain or domain:port", hm.Host)
		}
		u := &url.URL{Scheme: "http", Host: hm.Host, Path: "/"}
		if hm.TLS {
			u.Scheme = "https"
		}
		if u.Host == "" {
			u.Host = addr
		}
		if udpMode == "force" && !hm.TLS {
			return nil, errors.New("httpmask: udp-mode force takes HTTP/3, which needs tls")
		}
		tc, err := ca.GetTLSConfig(ca.Option{TLSConfig: &tls.Config{ServerName: u.Hostname()}})
		if err != nil {
			return nil, err
		}
		newHTTP = func() *httpht.Dialer {
			if udpMode == "force" {
				return httpht.NewH3Dialer(u.String(), option.ServerKey, tc, func(ctx context.Context, _ string) (net.PacketConn, net.Addr, error) {
					return outbound.listenPacket(ctx)
				})
			}
			return httpht.NewDialer(u.String(), option.ServerKey, tc, func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dial(ctx)
			})
		}
	} else {
		outbound.tcpQUIC = udpMode == "force"
		outbound.udpQUIC = udpMode != "off"
	}
	newClient := func(watch *pathWatch) (*sudokuV2Client, error) {
		client := &sudokuV2Client{Client: tsudoku.NewClient(hs, conns), http: newHTTP()}
		client.ListenPacket = func(ctx context.Context) (net.PacketConn, net.Addr, error) {
			pc, addr, err := outbound.listenPacket(ctx)
			if err != nil {
				return nil, nil, err
			}
			return watch.watchPacketConn(pc), addr, nil
		}
		client.Dial = func(ctx context.Context) (net.Conn, error) {
			dial := dial
			if client.http != nil {
				dial = func(context.Context) (net.Conn, error) { return client.http.Dial() }
			}
			c, err := dial(ctx)
			if err != nil {
				return nil, err
			}
			return watch.watchConn(c), nil
		}
		return client, nil
	}
	if outbound.client, err = newSharedClient(newClient, (*sudokuV2Client).Close); err != nil {
		return nil, err
	}
	if outbound.quicClient, err = newSharedClient(newClient, (*sudokuV2Client).Close); err != nil {
		return nil, err
	}
	return outbound, nil
}
