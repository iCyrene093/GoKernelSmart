package outbound

import (
	"context"
	"net"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/proxydialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	mux "github.com/metacubex/sing-mux"
	"github.com/metacubex/sing/common"
	E "github.com/metacubex/sing/common/exceptions"
	M "github.com/metacubex/sing/common/metadata"
)

// A server takes only so many streams on a connection: 250 with h2mux, and 1000 with the yamux of
// this kernel. Yamux resets the ones beyond, and the client doesn't tell them from streams whose
// destination can't be reached. H2mux lets them wait until others end, and while it looks for a
// connection with room it doesn't count those that are just being opened. So stay below, also
// because some of those that ended may still count for the server.
const (
	h2muxMaxStreams = 200
	yamuxMaxStreams = 800
)

type SingMux struct {
	ProxyAdapter
	client  *sharedClient[*mux.Client]
	onlyTcp bool
	yamux   bool
}

type SingMuxOption struct {
	Enabled        bool         `proxy:"enabled,omitempty"`
	Protocol       string       `proxy:"protocol,omitempty"`
	MaxConnections int          `proxy:"max-connections,omitempty"`
	MinStreams     int          `proxy:"min-streams,omitempty"`
	MaxStreams     int          `proxy:"max-streams,omitempty"`
	Padding        bool         `proxy:"padding,omitempty"`
	Statistic      bool         `proxy:"statistic,omitempty"`
	OnlyTcp        bool         `proxy:"only-tcp,omitempty"`
	BrutalOpts     BrutalOption `proxy:"brutal-opts,omitempty"`
}

type BrutalOption struct {
	Enabled bool   `proxy:"enabled,omitempty"`
	Up      string `proxy:"up,omitempty"`
	Down    string `proxy:"down,omitempty"`
}

func (s *SingMux) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	c, err := s.client.Dial(ctx, func(client *mux.Client) (net.Conn, error) {
		conn, err := client.DialContext(ctx, "tcp", M.ParseSocksaddrHostPort(metadata.String(), metadata.DstPort))
		if err != nil || !s.yamux {
			return conn, err
		}
		return newYamuxConn(conn), nil
	})
	if err != nil {
		return nil, err
	}
	return NewConn(c, s), err
}

func (s *SingMux) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (_ C.PacketConn, err error) {
	if s.onlyTcp {
		return s.ProxyAdapter.ListenPacketContext(ctx, metadata)
	}
	if err = s.ProxyAdapter.ResolveUDP(ctx, metadata); err != nil {
		return nil, err
	}
	pc, err := s.client.ListenPacket(ctx, func(client *mux.Client) (net.PacketConn, error) {
		pc, err := client.ListenPacket(ctx, M.SocksaddrFromNet(metadata.UDPAddr()))
		if err != nil {
			return nil, err
		}
		if pc == nil {
			return nil, E.New("packetConn is nil")
		}
		return N.NewThreadSafePacketConn(pc), nil
	})
	if err != nil {
		return nil, err
	}
	return NewPacketConn(pc, s), nil
}

func (s *SingMux) SupportUDP() bool {
	if s.onlyTcp {
		return s.ProxyAdapter.SupportUDP()
	}
	return true
}

func (s *SingMux) SupportUOT() bool {
	if s.onlyTcp {
		return s.ProxyAdapter.SupportUOT()
	}
	return true
}

func (s *SingMux) ProxyInfo() C.ProxyInfo {
	info := s.ProxyAdapter.ProxyInfo()
	info.SMUX = true
	return info
}

// Close implements C.ProxyAdapter
func (s *SingMux) Close() error {
	if s.client != nil {
		_ = s.client.Close()
	}
	return s.ProxyAdapter.Close()
}

func NewSingMux(option SingMuxOption, proxy ProxyAdapter) (ProxyAdapter, error) {
	// TODO
	// "TCP Brutal is only supported on Linux-based systems"

	timeout := C.DefaultTCPTimeout
	if (option.Protocol == "" || option.Protocol == "h2mux") && !option.BrutalOpts.Enabled {
		// H2mux drops a stream whose response header is not there in time, but some
		// servers only send it along with the first data of the target. The dial has
		// its own limit, and a dead connection is found by the watch.
		timeout = 24 * time.Hour
	}

	connStreams := 0
	switch option.Protocol {
	case "", "h2mux":
		connStreams = h2muxMaxStreams
	case "yamux":
		connStreams = yamuxMaxStreams
	}
	maxStreams := connStreams       // on all connections of a client
	if !option.BrutalOpts.Enabled { // that has a single connection
		maxStreams *= option.MaxConnections
		if connStreams > 0 && option.MaxStreams > connStreams {
			option.MaxStreams = connStreams
		}
	}

	client, err := newSharedClient(func(watch *pathWatch) (*mux.Client, error) {
		var dialer C.Dialer = peerTimeoutDialer{proxydialer.New(proxy, option.Statistic), watch}
		if option.Protocol == "yamux" {
			dialer = patientDialer{dialer}
		}
		return mux.NewClient(mux.Options{
			Dialer:         proxydialer.NewSingDialer(dialer),
			Logger:         log.SingLogger,
			Protocol:       option.Protocol,
			MaxConnections: option.MaxConnections,
			MinStreams:     option.MinStreams,
			MaxStreams:     option.MaxStreams,
			Padding:        option.Padding,
			TCPTimeout:     timeout,
			Brutal: mux.BrutalOptions{
				Enabled:    option.BrutalOpts.Enabled,
				SendBPS:    utils.StringToBps(option.BrutalOpts.Up),
				ReceiveBPS: utils.StringToBps(option.BrutalOpts.Down),
			},
		})
	}, (*mux.Client).Close)
	if err != nil {
		return nil, err
	}
	client.maxStreams = maxStreams
	outbound := &SingMux{
		ProxyAdapter: proxy,
		client:       client,
		onlyTcp:      option.OnlyTcp,
		yamux:        option.Protocol == "yamux",
	}
	return outbound, nil
}

type yamuxStream interface {
	SetReadDeadline(t time.Time) error
	CloseWrite() error
	Reset() error
}

// yamuxConn tells the server when nobody reads the stream anymore. Yamux itself only says
// that nothing more will be written. A server that still has something to send would wait
// for the window to open, and keep the connection to the target for as long as that takes.
type yamuxConn struct {
	N.ExtendedConn
	stream yamuxStream
}

func newYamuxConn(conn net.Conn) net.Conn {
	stream, ok := common.Cast[yamuxStream](conn)
	if !ok {
		return conn
	}
	return &yamuxConn{N.NewExtendedConn(conn), stream}
}

func (c *yamuxConn) CloseWrite() error { return c.stream.CloseWrite() }

func (c *yamuxConn) Close() error {
	// The others wait for as long as the connection takes nothing more, like on a dead path.
	_ = c.stream.SetReadDeadline(time.Unix(1, 0))
	_ = c.stream.CloseWrite() // before the reset, or the server could drop what was written
	_ = c.stream.Reset()      // does nothing if the server has finished too
	return c.ExtendedConn.Close()
}

func (c *yamuxConn) Upstream() any           { return c.ExtendedConn }
func (c *yamuxConn) ReaderReplaceable() bool { return true }
func (c *yamuxConn) WriterReplaceable() bool { return true }
