package mekya

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/httputils"
	tlsC "github.com/metacubex/mihomo/component/tls"
	"github.com/metacubex/mihomo/transport/mkcp"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
)

type DialFunc func(ctx context.Context) (net.Conn, error)

const (
	http2NextProtoTLS = "h2"

	dialTimeout = 5 * time.Second
	h2Ping      = 15 * time.Second // silence after which HTTP/2 pings the server
)

type Client struct {
	ctx    context.Context
	cancel context.CancelFunc
	cfg    Config
	url    string
	rt     http.RoundTripper
	once   sync.Once

	mu        sync.Mutex
	lingering int // closed connections with something left to deliver
	closed    bool
}

func NewClient(ctx context.Context, dial DialFunc, cfg Config) (*Client, error) {
	ctx, cancel := context.WithCancel(ctx)
	roundTripURL, err := normalizeURL(cfg.URL)
	if err != nil {
		cancel()
		return nil, err
	}
	c := &Client{
		ctx:    ctx,
		cancel: cancel,
		cfg:    cfg,
		url:    roundTripURL,
		rt:     newRoundTripper(dial, cfg.H2PoolSize),
	}
	return c, nil
}

func (c *Client) Dial(ctx context.Context) (net.Conn, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := c.newSession()
	if err != nil {
		return nil, err
	}
	conn, err := mkcp.Dial(ctx, raw, c.cfg.KCP)
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	return &clientConn{Conn: conn, raw: raw, client: c}, nil
}

// Close waits in the background for closed connections that have something left to deliver.
func (c *Client) Close() error {
	c.mu.Lock()
	closed, lingering := c.closed, c.lingering
	c.closed = true
	c.mu.Unlock()
	if lingering == 0 {
		c.shutdown()
	} else if !closed {
		time.AfterFunc(maxLinger, c.shutdown)
	}
	return nil
}

func (c *Client) linger(n int) {
	c.mu.Lock()
	c.lingering += n
	last := c.closed && c.lingering == 0
	c.mu.Unlock()
	if last {
		c.shutdown()
	}
}

func (c *Client) shutdown() {
	c.once.Do(func() {
		c.cancel()
		httputils.CloseTransport(c.rt)
	})
}

func newRoundTripper(dial DialFunc, h2PoolSize int) http.RoundTripper {
	rt := &alpnAwareRoundTripper{
		dial:          dial,
		connectWithH1: make(map[string]bool),
		pendingConn:   make(map[pendingConnKey]*pendingConn),
	}
	rt.h1 = &http.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return rt.dialOrGetTLSWithExpectedALPN(ctx, addr, false)
		},
		DisableCompression: true,
	}
	rt.h2 = newH2RoundTripper(h2PoolSize, func() dialTLSContextFunc {
		return new(sharedDial).wrap(func(ctx context.Context, network, addr string) (net.Conn, error) {
			return rt.dialOrGetTLSWithExpectedALPN(ctx, addr, true)
		})
	})
	return rt
}

type dialTLSContextFunc = func(ctx context.Context, network, addr string) (net.Conn, error)

// errSharedDial tells a request to try again, another connection is there now.
var errSharedDial = errors.New("mekya: another connection was made meanwhile, try again")

// sharedDial lets the requests of one http.Transport wait for the same dial. The transport
// starts one for each request that finds no connection, and doesn't know that many of them
// can share one.
type sharedDial struct {
	mu    sync.Mutex
	err   error // of the last dial
	ended time.Time
}

func (d *sharedDial) wrap(dial dialTLSContextFunc) dialTLSContextFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		begin := time.Now()
		d.mu.Lock()
		defer d.mu.Unlock()
		if begin.Before(d.ended) {
			if d.err != nil {
				return nil, d.err
			}
			return nil, errSharedDial
		}
		conn, err := dial(ctx, network, addr)
		d.err, d.ended = err, time.Now()
		return conn, err
	}
}

// maxH2PoolSize keeps a wrong size, which may come from a subscription, from using
// up the memory.
const maxH2PoolSize = 256

func newH2RoundTripper(h2PoolSize int, newDial func() dialTLSContextFunc) http.RoundTripper {
	newTransport := func() http.RoundTripper {
		protocols := new(http.Protocols)
		// use h2c mode to disallow the net/http fallback to http1.1
		//
		// Note that this usage is only applicable to our own net/http fork.
		// The standard library also needs to mask the tls.Conn type for the conn returned by DialTLSContext,
		// see: https://github.com/golang/go/issues/79293#issuecomment-4426393534
		protocols.SetUnencryptedHTTP2(true)
		return &http.Transport{
			DialTLSContext:     newDial(),
			DisableCompression: true,
			Protocols:          protocols,
			// without pings, sessions keep using a connection whose path has died
			HTTP2: &http.HTTP2Config{SendPingTimeout: h2Ping},
		}
	}
	if h2PoolSize > maxH2PoolSize {
		h2PoolSize = maxH2PoolSize
	}
	if h2PoolSize >= 2 {
		pool := &roundTripperPool{roundTrippers: make([]http.RoundTripper, h2PoolSize)}
		for i := range pool.roundTrippers {
			pool.roundTrippers[i] = newTransport()
		}
		return pool
	}
	return newTransport()
}

var (
	errUnexpectedALPN        = errors.New("mekya: incorrect ALPN negotiated, try again")
	errUnexpectedALPNTooMany = errors.New("mekya: incorrect ALPN negotiated")
)

type alpnAwareRoundTripper struct {
	mu            sync.Mutex
	connectWithH1 map[string]bool
	pendingConn   map[pendingConnKey]*pendingConn

	dial DialFunc
	h1   http.RoundTripper
	h2   http.RoundTripper
}

type pendingConnKey struct {
	addr string
	h2   bool
}

func (r *alpnAwareRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, fmt.Errorf("mekya: unsupported url scheme %q", req.URL.Scheme)
	}
	addr := roundTripAddr(req)
	for retry := 0; retry < 5; {
		var rt http.RoundTripper
		if r.shouldConnectWithH1(addr) {
			rt = r.h1
		} else {
			rt = r.h2
		}
		resp, err := rt.RoundTrip(req)
		switch {
		case errors.Is(err, errUnexpectedALPN):
			retry++
		case errors.Is(err, errSharedDial) && req.Context().Err() == nil:
		default:
			return resp, err
		}
	}
	return nil, errUnexpectedALPNTooMany
}

func (r *alpnAwareRoundTripper) Close() error {
	r.mu.Lock()
	pending := r.pendingConn
	r.pendingConn = nil
	r.mu.Unlock()

	for _, conn := range pending {
		conn.close()
	}
	httputils.CloseTransport(r.h1)
	httputils.CloseTransport(r.h2)
	return nil
}

func (r *alpnAwareRoundTripper) shouldConnectWithH1(addr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.connectWithH1[addr]
}

func (r *alpnAwareRoundTripper) dialOrGetTLSWithExpectedALPN(ctx context.Context, addr string, expectedH2 bool) (net.Conn, error) {
	r.mu.Lock()
	conn, err := r.beforeDialLocked(addr, expectedH2)
	r.mu.Unlock()
	if conn != nil || err != nil {
		return conn, err
	}

	// http.Transport doesn't cancel a dial along with its request, so a server
	// that never answers the handshake would keep it forever. Don't hold the lock: a
	// handshake takes a few round trips, and the other connections need some too.
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	conn, err = r.dial(dialCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	tlsState := tlsC.GetTLSConnectionState(conn)
	protocolIsH2 := tlsState.NegotiatedProtocol == http2NextProtoTLS

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pendingConn == nil {
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	if !tlsState.HandshakeComplete || protocolIsH2 == expectedH2 {
		return conn, nil
	}

	r.putPendingConnLocked(addr, protocolIsH2, conn)
	r.connectWithH1[addr] = !protocolIsH2
	return nil, errUnexpectedALPN
}

// beforeDialLocked returns neither a connection nor an error if a dial is needed.
func (r *alpnAwareRoundTripper) beforeDialLocked(addr string, expectedH2 bool) (net.Conn, error) {
	if r.pendingConn == nil {
		return nil, net.ErrClosed
	}
	if r.connectWithH1[addr] == expectedH2 {
		return nil, errUnexpectedALPN
	}
	return r.getPendingConnLocked(addr, expectedH2), nil
}

func (r *alpnAwareRoundTripper) getPendingConnLocked(addr string, h2 bool) net.Conn {
	if r.pendingConn == nil {
		return nil
	}
	key := pendingConnKey{addr: addr, h2: h2}
	pending := r.pendingConn[key]
	if pending == nil {
		return nil
	}
	delete(r.pendingConn, key)
	return pending.claim()
}

func (r *alpnAwareRoundTripper) putPendingConnLocked(addr string, h2 bool, conn net.Conn) {
	if r.pendingConn == nil {
		_ = conn.Close()
		return
	}
	key := pendingConnKey{addr: addr, h2: h2}
	if old := r.pendingConn[key]; old != nil {
		old.close()
	}
	r.pendingConn[key] = newPendingConn(conn)
}

func roundTripAddr(req *http.Request) string {
	port := req.URL.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(req.URL.Hostname(), port)
}

type pendingConn struct {
	conn    net.Conn
	timer   *time.Timer
	mu      sync.Mutex
	claimed bool
}

func newPendingConn(conn net.Conn) *pendingConn {
	p := &pendingConn{conn: conn}
	p.timer = time.AfterFunc(time.Minute, p.close)
	return p
}

func (p *pendingConn) claim() net.Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.claimed {
		return nil
	}
	p.claimed = true
	if p.timer != nil {
		p.timer.Stop()
	}
	return p.conn
}

func (p *pendingConn) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.claimed {
		return
	}
	p.claimed = true
	if p.timer != nil {
		p.timer.Stop()
	}
	_ = p.conn.Close()
}

type roundTripperPool struct {
	mu            sync.Mutex
	next          int
	roundTrippers []http.RoundTripper
}

func (p *roundTripperPool) RoundTrip(req *http.Request) (*http.Response, error) {
	p.mu.Lock()
	rt := p.roundTrippers[p.next]
	p.next = (p.next + 1) % len(p.roundTrippers)
	p.mu.Unlock()
	return rt.RoundTrip(req)
}

func (p *roundTripperPool) Close() error {
	for _, rt := range p.roundTrippers {
		httputils.CloseTransport(rt)
	}
	return nil
}

func (c *Client) newSession() (*requestClientSession, error) {
	sessionID := make([]byte, 16)
	if _, err := rand.Read(sessionID); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(c.ctx)
	session := &requestClientSession{
		ctx:                    ctx,
		cancel:                 cancel,
		sessionID:              sessionID,
		url:                    c.url,
		currentPollingInterval: c.cfg.pollingIntervalInitial(),
		maxRequestSize:         c.cfg.MaxRequestSize,
		maxWriteDelay:          c.cfg.MaxWriteDelay,
		writerChan:             make(chan []byte, 256),
		readerChan:             make(chan []byte, 256),
		room:                   make(chan struct{}, 1),
		deadlines:              newPipeDeadlines(),
		rt:                     c.rt,
	}
	go session.keepRunning()
	return session, nil
}

// closeLinger is for the polls that tell the server that a connection ended.
const closeLinger = time.Second

// maxLinger is how long a closed Client waits for its connections to linger.
const maxLinger = 5 * time.Second

type clientConn struct {
	*mkcp.Conn
	raw    *requestClientSession
	client *Client
	once   sync.Once
}

// Close ends the session only after what was written has been delivered.
func (c *clientConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.client.linger(1)
		go c.linger()
	})
	return err
}

func (c *clientConn) linger() {
	defer c.client.linger(-1)
	select {
	case <-c.Flushed():
	case <-c.raw.ctx.Done():
		return
	}
	timer := time.NewTimer(closeLinger)
	defer timer.Stop()
	select {
	case <-timer.C:
		_ = c.raw.Close()
	case <-c.raw.ctx.Done():
	}
}

func (c *clientConn) LocalAddr() net.Addr {
	if addr := c.raw.LocalAddr(); addr != nil {
		return addr
	}
	return c.Conn.LocalAddr()
}

func (c *clientConn) RemoteAddr() net.Addr {
	if addr := c.raw.RemoteAddr(); addr != nil {
		return addr
	}
	return c.Conn.RemoteAddr()
}

type requestClientSession struct {
	ctx                    context.Context
	cancel                 context.CancelFunc
	sessionID              []byte
	rt                     http.RoundTripper
	url                    string
	currentPollingInterval int
	maxRequestSize         int
	maxWriteDelay          int
	inFlight               atomic.Int64  // requests
	waiting                atomic.Int64  // those that wait for a connection
	room                   chan struct{} // has a token after one of both went down
	writerChan             chan []byte
	readerChan             chan []byte
	nextWrite              []byte
	deadlines              pipeDeadlines
	addrMu                 sync.RWMutex
	localAddr              net.Addr
	remoteAddr             net.Addr
}

func (s *requestClientSession) keepRunning() {
	for s.ctx.Err() == nil {
		s.runOnce()
	}
}

func (s *requestClientSession) runOnce() {
	requestBody := bytes.NewBuffer(nil)
	waitTimer := time.NewTimer(time.Duration(s.currentPollingInterval) * time.Millisecond)
	defer waitTimer.Stop()
	seenPacket := false

	if s.nextWrite != nil {
		seenPacket = true
		if !waitTimer.Stop() {
			select {
			case <-waitTimer.C:
			default:
			}
		}
		waitTimer.Reset(s.writeDelay())
		if !s.writePacket(requestBody, s.nextWrite) {
			return
		}
		s.nextWrite = nil
	}

copyFromChan:
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-waitTimer.C:
			break copyFromChan
		case packet := <-s.writerChan:
			if !seenPacket {
				seenPacket = true
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
				waitTimer.Reset(s.writeDelay())
			}
			if !s.writePacket(requestBody, packet) {
				break copyFromChan
			}
		}
	}

	if requestBody.Len() == 0 && s.waiting.Load() > 0 {
		return // it only asks for packets, and those that wait will do that too
	}
	if !s.awaitRoom(requestBody) {
		return
	}
	s.inFlight.Add(1)
	s.waiting.Add(1)
	go func() {
		defer s.signalRoom()
		defer s.inFlight.Add(-1)
		s.roundTrip(requestBody.Bytes())
	}()
}

// awaitRoom holds a request back while too many are under way, and adds what comes meanwhile.
// When the path is dead, each retransmission would otherwise make one more, and with the
// many connections that applications try to open, hundreds of thousands. Once the path
// works again, nothing new gets through before all of them are done.
func (s *requestClientSession) awaitRoom(requestBody *bytes.Buffer) bool {
	for s.waiting.Load() >= maxWaiting || s.inFlight.Load() >= 2*maxInFlight {
		select {
		case <-s.ctx.Done():
			return false
		case <-s.room:
		case packet := <-s.writerChan:
			if s.nextWrite == nil && requestBody.Len() < maxHeld { // else it is lost, and mkcp sends it again
				s.writePacket(requestBody, packet)
			}
		}
	}
	return true
}

func (s *requestClientSession) signalRoom() {
	select {
	case s.room <- struct{}{}:
	default:
	}
}

const (
	defaultMaxWriteDelay = 80 * time.Millisecond
	maxWaiting           = 16
	maxInFlight          = 256
	maxHeld              = 64 << 10 // bytes
)

// writeDelay is how long a request waits for more packets after the first. The server
// keeps each one for seconds, as it may have something to send. With a request for every
// packet, thousands would wait for a connection on a path with some latency, and the
// retransmissions would make it ever more.
func (s *requestClientSession) writeDelay() time.Duration {
	if s.maxWriteDelay > 0 {
		return time.Duration(s.maxWriteDelay) * time.Millisecond
	}
	if s.waiting.Load() < maxWaiting && s.inFlight.Load() < maxInFlight {
		return 0
	}
	return defaultMaxWriteDelay
}

func (s *requestClientSession) writePacket(requestBody *bytes.Buffer, packet []byte) bool {
	sizeOffset := packetBundleOverhead + len(packet)
	if s.maxRequestSize > 0 && requestBody.Len()+sizeOffset > s.maxRequestSize {
		s.nextWrite = packet
		return false
	}
	if err := writePacketBundle(requestBody, packet); err != nil {
		return false
	}
	return true
}

// roundTrip is for a request that waiting has counted.
func (s *requestClientSession) roundTrip(body []byte) {
	var once sync.Once
	gotConn := func() {
		once.Do(func() {
			s.waiting.Add(-1)
			s.signalRoom()
		})
	}
	defer gotConn()
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			gotConn()
			if info.Conn != nil {
				s.setUnderlyingAddr(info.Conn)
			}
		},
	}
	ctx := httptrace.WithClientTrace(s.ctx, trace)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("X-Session-ID", base64.RawURLEncoding.EncodeToString(s.sessionID))
	resp, err := s.rt.RoundTrip(req)
	gotConn()
	if err != nil {
		return
	}
	defer resp.Body.Close()
	for {
		packet, err := readPacketBundle(resp.Body)
		if err != nil {
			return
		}
		select {
		case <-s.ctx.Done():
			return
		case s.readerChan <- packet:
		}
	}
}

func (s *requestClientSession) Read(p []byte) (int, error) {
	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	case <-s.deadlines.read.Wait():
		return 0, os.ErrDeadlineExceeded
	case packet := <-s.readerChan:
		return copy(p, packet), nil
	}
}

func (s *requestClientSession) Write(p []byte) (int, error) {
	packet := append([]byte(nil), p...)
	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	case <-s.deadlines.write.Wait():
		return 0, os.ErrDeadlineExceeded
	case s.writerChan <- packet:
		return len(p), nil
	}
}

func (s *requestClientSession) Close() error {
	s.cancel()
	return nil
}

func (s *requestClientSession) setUnderlyingAddr(conn net.Conn) {
	s.addrMu.Lock()
	s.localAddr = conn.LocalAddr()
	s.remoteAddr = conn.RemoteAddr()
	s.addrMu.Unlock()
}

func (s *requestClientSession) LocalAddr() net.Addr {
	s.addrMu.RLock()
	defer s.addrMu.RUnlock()
	return s.localAddr
}

func (s *requestClientSession) RemoteAddr() net.Addr {
	s.addrMu.RLock()
	defer s.addrMu.RUnlock()
	return s.remoteAddr
}

func (s *requestClientSession) SetDeadline(t time.Time) error {
	return s.deadlines.SetDeadline(t)
}

func (s *requestClientSession) SetReadDeadline(t time.Time) error {
	return s.deadlines.SetReadDeadline(t)
}

func (s *requestClientSession) SetWriteDeadline(t time.Time) error {
	return s.deadlines.SetWriteDeadline(t)
}

var _ net.Conn = (*requestClientSession)(nil)

func normalizeURL(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("mekya: empty url")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" {
		u.Scheme = "https"
	}
	if u.Scheme != "https" {
		return "", fmt.Errorf("mekya: unsupported url scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("mekya: empty url host")
	}
	return u.String(), nil
}
