package trusttunnel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	atomic2 "github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/httputils"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/once"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/vmess"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
	"github.com/metacubex/quic-go"
	"golang.org/x/exp/slices"
)

type DialOptionsFunc func() []dialer.Option

type ClientOptions struct {
	Dialer                C.Dialer
	DialOptions           DialOptionsFunc // for quic
	Server                string
	Username              string
	Password              string
	TLSConfig             *vmess.TLSConfig
	QUIC                  bool
	QUICCongestionControl string
	QUICCwnd              int
	QUICBBRProfile        string
	HealthCheck           bool
	MaxConnections        int
	MinStreams            int
	MaxStreams            int
}

type Client struct {
	ctx              context.Context
	cancel           context.CancelFunc
	dialer           C.Dialer
	dialOptions      DialOptionsFunc
	server           string
	auth             string
	roundTripper     http.RoundTripper
	startOnce        sync.Once
	healthCheck      bool
	healthCheckTimer *time.Timer
	count            atomic.Int64

	reads    atomic.Uint64
	tcpConns sync.Map // *readCounter -> struct{}, the open ones
	quicConn atomic.Pointer[quic.Conn]
	retired  atomic.Bool

	seen  uint64    // received at since, both guarded by PoolClient.mutex
	since time.Time // of the first stream after which nothing arrived

	network time.Time // the last change of the network before the connection was made
}

// stallTimeout is how long nothing may arrive on a connection, while new streams are
// opened on it, before it is taken as stalled.
const stallTimeout = 5 * time.Second

// received changes when something arrives. It is 0 without a connection.
func (c *Client) received() uint64 {
	if quicConn := c.quicConn.Load(); quicConn != nil {
		// Each packet that the peer acknowledges brings a new measurement. It also sends
		// keepalives, which may still arrive when only the other direction is dead.
		return uint64(quicConn.ConnectionStats().LatestRTT)
	}
	return c.reads.Load()
}

// use is called for each new stream.
func (c *Client) use(now time.Time) {
	if received := c.received(); received == 0 || received != c.seen {
		c.seen, c.since = received, now
	}
	if c.seen == 0 {
		c.network = iface.LastChange()
	}
}

// stalled tells whether the path of the connection looks dead: the server reacts to every
// stream, but nothing arrived since one was opened. The transport takes much longer to
// notice, and a new connection would work meanwhile.
func (c *Client) stalled(now time.Time) bool {
	received := c.received() // 0 without a connection, there is nothing to replace then
	return received != 0 && received == c.seen && now.Sub(c.since) >= stallTimeout || c.quicConn.Load() == nil && c.dead(stallTimeout, false)
}

// dead tells whether nothing got to the server for d because the path is dead, when something
// was sent, and whether something arrived since. Then one of the connections may still work.
func (c *Client) dead(d time.Duration, arrived bool) bool {
	if c.quicConn.Load() != nil { // the server answers each packet
		return !arrived
	}
	conns, dead := 0, 0
	c.tcpConns.Range(func(conn, _ any) bool {
		conns++
		if N.Unacknowledged(conn.(*readCounter)) >= d {
			dead++
		}
		return true
	})
	return dead > 0 && (!arrived || dead == conns)
}

// retire closes the client after its last stream, which may go on if the path recovers.
func (c *Client) retire() {
	c.retired.Store(true)
	if c.count.Load() == 0 {
		_ = c.Close()
	}
}

type readCounter struct {
	net.Conn
	client *Client
}

func (c *readCounter) Upstream() any { return c.Conn }

func (c *readCounter) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.client.reads.Add(1)
	}
	return n, err
}

func (c *readCounter) Close() error {
	c.client.tcpConns.Delete(c)
	return c.Conn.Close()
}

func NewClient(ctx context.Context, options ClientOptions) (client *Client, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	client = &Client{
		ctx:         ctx,
		cancel:      cancel,
		dialer:      options.Dialer,
		dialOptions: options.DialOptions,
		server:      options.Server,
		auth:        buildAuth(options.Username, options.Password),
	}
	if options.QUIC {
		if len(options.TLSConfig.NextProtos) == 0 {
			options.TLSConfig.NextProtos = []string{"h3"}
		} else if !slices.Contains(options.TLSConfig.NextProtos, "h3") {
			return nil, errors.New("require alpn h3")
		}
		err = client.quicRoundTripper(options.TLSConfig, options.QUICCongestionControl, options.QUICCwnd, options.QUICBBRProfile)
		if err != nil {
			return nil, err
		}
	} else {
		if len(options.TLSConfig.NextProtos) == 0 {
			options.TLSConfig.NextProtos = []string{"h2"}
		} else if !slices.Contains(options.TLSConfig.NextProtos, "h2") {
			return nil, errors.New("require alpn h2")
		}
		client.h2RoundTripper(options.TLSConfig)
	}
	if options.HealthCheck {
		client.healthCheck = true
	}
	return client, nil
}

// dialTimeout covers connecting and the TLS handshake. The transport detaches a dial
// from the stream that needs it, so without a limit every attempt would leave a
// connection behind for good when the server accepts and then stays silent.
var dialTimeout = 10 * time.Second

// peerTimeout leaves the system the time to go on after an outage: it may retransmit only
// after twice as long as that took. New streams avoid a dead connection long before.
const peerTimeout = 60 * time.Second

func (c *Client) h2RoundTripper(tlsConfig *vmess.TLSConfig) {
	// use h2c mode to disallow the net/http fallback to http1.1
	//
	// Note that this usage is only applicable to our own net/http fork.
	// The standard library also needs to mask the tls.Conn type for the conn returned by DialTLSContext,
	// see: https://github.com/golang/go/issues/79293#issuecomment-4426393534
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	c.roundTripper = &http.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, dialTimeout)
			defer cancel()
			// Streams share the connection, and nothing else ends them when it died.
			conn, err := c.dialer.DialContext(dialer.WithPeerTimeout(ctx, peerTimeout), network, c.server)
			if err != nil {
				return nil, err
			}
			counter := &readCounter{Conn: conn, client: c}
			c.tcpConns.Store(counter, struct{}{})
			tlsConn, err := vmess.StreamTLSConn(ctx, counter, tlsConfig)
			if err != nil {
				_ = counter.Close()
				return nil, err
			}
			return tlsConn, nil
		},
		Protocols:       protocols,
		IdleConnTimeout: DefaultSessionTimeout,
	}
}

func (c *Client) start() {
	if c.healthCheck {
		c.healthCheckTimer = time.NewTimer(DefaultHealthCheckTimeout)
		go c.loopHealthCheck()
	}
}

func (c *Client) loopHealthCheck() {
	for {
		select {
		case <-c.healthCheckTimer.C:
		case <-c.ctx.Done():
			c.healthCheckTimer.Stop()
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, DefaultHealthCheckTimeout)
		_ = c.HealthCheck(ctx)
		cancel()
	}
}

func (c *Client) resetHealthCheckTimer() {
	if c.healthCheckTimer == nil {
		return
	}
	c.healthCheckTimer.Reset(DefaultHealthCheckTimeout)
}

func (c *Client) roundTrip(ctx context.Context, request *http.Request, conn *httpConn) error {
	c.startOnce.Do(c.start)
	pipeReader, pipeWriter := httputils.NewUploadPipe()
	request.Body = pipeReader
	*conn = httpConn{
		writer:  pipeWriter,
		created: make(chan struct{}),
	}
	c.count.Add(1)
	conn.closeFn = once.OnceFunc(func() {
		if c.count.Add(-1) == 0 && c.retired.Load() {
			_ = c.Close()
		}
	})
	requestCtx, cancel := context.WithCancel(c.ctx) // requestCtx must alive during conn not closed
	conn.cancelFn = cancel                          // cancel ctx when conn closed

	// Use gotConn to detect when TCP connection is established, so we can
	// return the conn immediately without waiting for the HTTP response.
	gotConn := make(chan bool, 1)
	addrCtx := httputils.NewAddrContext(&conn.NetAddr, requestCtx)
	streamCtx := httptrace.WithClientTrace(addrCtx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			select {
			case gotConn <- true:
			default: // GotConn maybe called multiple times, ignore the second and later calls
			}
		},
	})

	var requestErr atomic2.TypedValue[error]
	answer := new(N.AnswerWait)
	answer.Watch(c.received, c.dead, cancel)
	go func() {
		request = request.WithContext(streamCtx)
		response, err := httputils.RoundTripUpload(c.roundTripper, request)
		answer.Done()
		if err != nil {
			requestErr.Store(err)
			close(gotConn)
			_ = pipeWriter.CloseWithError(err)
			_ = pipeReader.CloseWithError(err)
			conn.setup(nil, err)
		} else if response.StatusCode != http.StatusOK {
			_ = response.Body.Close()
			err = fmt.Errorf("unexpected status code: %d", response.StatusCode)
			requestErr.Store(err)
			_ = pipeWriter.CloseWithError(err)
			_ = pipeReader.CloseWithError(err)
			conn.setup(nil, err)
		} else {
			c.resetHealthCheckTimer()
			conn.setup(response.Body, nil)
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gotConn:
		return requestErr.Load()
	}
}

func (c *Client) newConnectRequest(host, userAgent string) *http.Request {
	request := &http.Request{
		Method: http.MethodConnect,
		URL: &url.URL{
			Scheme: "https",
			Host:   c.server, // Use the proxy server authority so the pool keys reuse against the actual proxy endpoint.
		},
		Header: make(http.Header),
		Host:   host, // Send the actual CONNECT target as the Host header (:authority).
	}
	request.Header.Add("User-Agent", userAgent)
	request.Header.Add("Proxy-Authorization", c.auth)
	return request
}

func (c *Client) Dial(ctx context.Context, host string) (net.Conn, error) {
	request := c.newConnectRequest(host, TCPUserAgent)
	conn := &tcpConn{}
	err := c.roundTrip(ctx, request, &conn.httpConn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (c *Client) ListenPacket(ctx context.Context) (net.PacketConn, error) {
	request := c.newConnectRequest(UDPMagicAddress, UDPUserAgent)
	conn := &clientPacketConn{}
	err := c.roundTrip(ctx, request, &conn.httpConn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (c *Client) ListenICMP(ctx context.Context) (*IcmpConn, error) {
	request := c.newConnectRequest(ICMPMagicAddress, ICMPUserAgent)
	conn := &IcmpConn{}
	err := c.roundTrip(ctx, request, &conn.httpConn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (c *Client) Close() error {
	// Ends the health check too, which would otherwise connect again.
	c.cancel()
	httputils.CloseTransport(c.roundTripper)
	return nil
}

func (c *Client) ResetConnections() {
	httputils.CloseTransport(c.roundTripper)
	c.resetHealthCheckTimer()
}

func (c *Client) HealthCheck(ctx context.Context) error {
	defer c.resetHealthCheckTimer()
	request := c.newConnectRequest(HealthCheckMagicAddress, HealthCheckUserAgent)
	response, err := c.roundTripper.RoundTrip(request.WithContext(ctx))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status code: %d", response.StatusCode)
	}
	return nil
}

type PoolClient struct {
	mutex          sync.Mutex
	maxConnections int
	minStreams     int
	maxStreams     int
	ctx            context.Context
	options        ClientOptions
	clients        []*Client
	retired        []*Client // no new streams, see Client.retire
	closed         bool
}

func NewPoolClient(ctx context.Context, options ClientOptions) (*PoolClient, error) {
	maxConnections := options.MaxConnections
	minStreams := options.MinStreams
	maxStreams := options.MaxStreams
	if maxConnections == 0 && minStreams == 0 && maxStreams == 0 {
		maxConnections = 8
		minStreams = 5
	}
	client, err := NewClient(ctx, options) // reserve one client and verify the configuration
	if err != nil {
		return nil, err
	}
	return &PoolClient{
		maxConnections: maxConnections,
		minStreams:     minStreams,
		maxStreams:     maxStreams,
		ctx:            ctx,
		options:        options,
		clients:        []*Client{client},
	}, nil
}

func (c *PoolClient) Dial(ctx context.Context, host string) (net.Conn, error) {
	transport, err := c.getClient()
	if err != nil {
		return nil, err
	}
	return transport.Dial(ctx, host)
}

func (c *PoolClient) ListenPacket(ctx context.Context) (net.PacketConn, error) {
	transport, err := c.getClient()
	if err != nil {
		return nil, err
	}
	return transport.ListenPacket(ctx)
}

func (c *PoolClient) ListenICMP(ctx context.Context) (*IcmpConn, error) {
	transport, err := c.getClient()
	if err != nil {
		return nil, err
	}
	return transport.ListenICMP(ctx)
}

func (c *PoolClient) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var errs []error
	for _, t := range append(c.clients, c.retired...) {
		if err := t.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	c.clients, c.retired, c.closed = nil, nil, true
	return errors.Join(errs...)
}

func (c *PoolClient) getClient() (*Client, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, net.ErrClosed
	}
	now := time.Now()
	c.retireChangedLocked()
	c.retireStalledLocked(now)
	transport, err := c.selectClientLocked()
	if err != nil {
		return nil, err
	}
	transport.use(now)
	return transport, nil
}

// retireChangedLocked is for connections from before the network changed. They may be bound
// to an interface that isn't connected anymore.
func (c *PoolClient) retireChangedLocked() {
	change := iface.LastChange()
	c.clients = slices.DeleteFunc(c.clients, func(t *Client) bool {
		if t.network.Equal(change) || t.received() == 0 {
			return false
		}
		c.retired = append(c.retired, t)
		t.retire()
		return true
	})
}

func (c *PoolClient) retireStalledLocked(now time.Time) {
	c.retired = slices.DeleteFunc(c.retired, func(t *Client) bool { return t.count.Load() == 0 })
	var since time.Time // of the latest stream without an answer
	for _, t := range c.clients {
		if t.stalled(now) && t.since.After(since) {
			since = t.since
		}
	}
	if since.IsZero() {
		return
	}
	c.clients = slices.DeleteFunc(c.clients, func(t *Client) bool {
		// The path of those that weren't used after it, or without an answer either, is
		// most likely dead as well. One after another would take the timeout to find out.
		if received := t.received(); t.since.After(since) && (received == 0 || received != t.seen) {
			return false
		}
		c.retired = append(c.retired, t)
		t.retire()
		return true
	})
}

func (c *PoolClient) selectClientLocked() (*Client, error) {
	var transport *Client
	for _, t := range c.clients {
		if transport == nil || t.count.Load() < transport.count.Load() {
			transport = t
		}
	}
	if transport == nil {
		return c.newTransportLocked()
	}
	numStreams := int(transport.count.Load())
	if numStreams == 0 {
		return transport, nil
	}
	if c.maxConnections > 0 {
		if len(c.clients) >= c.maxConnections || numStreams < c.minStreams {
			return transport, nil
		}
	} else {
		if c.maxStreams > 0 && numStreams < c.maxStreams {
			return transport, nil
		}
	}
	return c.newTransportLocked()
}

func (c *PoolClient) newTransportLocked() (*Client, error) {
	transport, err := NewClient(c.ctx, c.options)
	if err != nil {
		return nil, err
	}
	c.clients = append(c.clients, transport)
	return transport, nil
}
