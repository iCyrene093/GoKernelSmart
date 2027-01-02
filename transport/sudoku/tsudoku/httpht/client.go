package httpht

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/tls"
)

const (
	pushers = 4 // pushes in flight per conn

	// What is written waits behind all that the server hasn't answered yet, also the first
	// bytes of another stream. So the limit of that follows what the path takes in time.
	maxUnanswered   = maxBuffer + pushers*maxPush
	firstUnanswered = 256 << 10
	minUnanswered   = 32 << 10
	slowPush        = 400 * time.Millisecond // longer than the fastest push, so the limit gets lower
	fastPush        = 200 * time.Millisecond

	h2Ping      = 15 * time.Second // silence after which HTTP/2 pings the server
	h3KeepAlive = 10 * time.Second // as http3 uses without a config of ours

	retryFor   = idle // the server forgets the conn then
	retryDelay = 500 * time.Millisecond
)

var errStatus = errors.New("httpht: unexpected response")

// Dialer opens connections through the HTTP server or CDN at a URL prefix.
type Dialer struct {
	url   string
	key   []byte
	hc    *http.Client
	local atomic.Value // the localAddr of the last dialed connection
}

type localAddr struct{ net.Addr }

// dialTimeout is for connecting, the TLS handshake has its own.
var dialTimeout = 10 * time.Second

// NewDialer takes the URL prefix and the server public key; its
// connections share one HTTP client, and over HTTP/2 one TCP connection.
// An https URL means TLS, with the URL's host as SNI and Host. If dial is
// not nil, it connects instead of a plain dial to the URL's host: to a
// CDN's address of choice, say. tc, if not nil, configures TLS.
func NewDialer(url, serverKey string, tc *tls.Config, dial func(ctx context.Context, network, addr string) (net.Conn, error)) *Dialer {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.MaxIdleConnsPerHost = 2*pushers + 2
	t.TLSClientConfig = tc
	// Without pings, connections would keep sharing a TCP connection whose path
	// has died until TCP itself gives up on it, many minutes later.
	t.HTTP2 = &http.HTTP2Config{SendPingTimeout: h2Ping}
	d := newDialer(url, serverKey, t)
	if dial == nil {
		dial = t.DialContext
	}
	// The transport detaches a dial from its request, and over HTTP/2 all
	// requests wait for the same one, so it must end on its own.
	timeout := dialTimeout
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		c, err := dial(ctx, network, addr)
		if err == nil {
			d.local.Store(localAddr{c.LocalAddr()})
		}
		return c, err
	}
	return d
}

// NewH3Dialer is NewDialer over HTTP/3, for an https URL: its connections
// share one QUIC connection. listen, if not nil, returns the socket to
// dial from and the address to reach for the URL's host:port addr.
func NewH3Dialer(url, serverKey string, tc *tls.Config, listen func(ctx context.Context, addr string) (net.PacketConn, net.Addr, error)) *Dialer {
	// A pull may stay silent for longer than QUIC's idle timeout.
	t := &http3.Transport{TLSClientConfig: tc, QUICConfig: &quic.Config{KeepAlivePeriod: h3KeepAlive}}
	if listen != nil {
		t.Dial = func(ctx context.Context, addr string, tc *tls.Config, qc *quic.Config) (*quic.Conn, error) {
			c, ra, err := listen(ctx, addr)
			if err != nil {
				return nil, err
			}
			conn, err := quic.DialEarly(ctx, c, ra, tc, qc)
			if err != nil {
				c.Close()
				return nil, err
			}
			go func() { // quic-go leaves closing c to its owner
				<-conn.Context().Done()
				c.Close()
			}()
			return conn, nil
		}
	}
	return newDialer(url, serverKey, t)
}

func newDialer(url, serverKey string, t http.RoundTripper) *Dialer {
	return &Dialer{url: strings.TrimRight(url, "/") + "/", key: deriveKey(serverKey), hc: &http.Client{Transport: t}}
}

// Dial returns a connection at once; requests go out in the background and
// failures surface on Read and Write.
func (d *Dialer) Dial() (net.Conn, error) {
	c := &clientConn{d: d, acks: make(map[uint32]bool), starts: make(map[uint32]time.Time), limit: firstUnanswered}
	rand.Read(c.sid[:])
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.cond.L = &c.mu
	var pw *io.PipeWriter
	c.pr, pw = io.Pipe()
	go c.pullLoop(pw)
	for i := 0; i < pushers; i++ {
		go c.pushLoop()
	}
	return c, nil
}

// clientConn is the client end of one carried connection.
type clientConn struct {
	d      *Dialer
	sid    [16]byte
	ctx    context.Context
	cancel context.CancelFunc
	pr     *io.PipeReader

	mu   sync.Mutex
	cond sync.Cond
	wbuf []byte          // written, not yet pushed
	sent int             // pushed, not yet answered
	seq  uint32          // of the next push
	low  uint32          // of the oldest push not yet answered
	acks map[uint32]bool // answered pushes after low
	err  error

	starts map[uint32]time.Time // of the pushes not yet answered

	limit   int           // of len(wbuf)+sent
	full    bool          // the limit was reached since it changed
	changed time.Time     // the last change of the limit
	fastest time.Duration // push, which is about the round trip

	started atomic.Bool  // the server has answered
	local   atomic.Value // the localAddr of the connection the last pull took
}

// post sends a request until it is answered. Requests may fail without the
// path being gone for good: a connection cannot be made while the network
// changes, or an idle one is closed just as a request takes it. Ending the
// conn then would end every stream on it. Asking again loses nothing: the
// server takes each push once, and refuses a pull it has already begun to
// answer.
func (c *clientConn) post(kind byte, seq uint32, body []byte) (*http.Response, error) {
	var failing time.Time
	for {
		resp, retry, err := c.try(kind, seq, body)
		if err == nil {
			c.started.Store(true)
			return resp, nil
		}
		now := time.Now()
		if failing.IsZero() {
			failing = now
		}
		if !retry || !c.started.Load() || now.Sub(failing) > retryFor {
			return nil, err
		}
		select {
		case <-time.After(retryDelay):
		case <-c.ctx.Done():
			return nil, err
		}
	}
}

// try sends a request once. It reports whether another try may help.
func (c *clientConn) try(kind byte, seq uint32, body []byte) (_ *http.Response, retry bool, err error) {
	ctx := c.ctx
	if kind == kindPull {
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { // not called over HTTP/2
			c.local.Store(localAddr{info.Conn.LocalAddr()})
		}})
	}
	t := token{sid: c.sid, kind: kind, seq: seq}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.d.url+t.encode(c.d.key), bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.d.hc.Do(req)
	if err != nil {
		return nil, true, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, resp.StatusCode >= http.StatusInternalServerError, errStatus // a CDN's, the server sends none of these
	}
	return resp, false, nil
}

// pullLoop keeps one pull open at a time, each taking over where the last
// ended.
func (c *clientConn) pullLoop(pw *io.PipeWriter) {
	for seq := uint32(0); ; seq++ {
		resp, err := c.post(kindPull, seq, nil)
		if err == nil {
			_, err = io.Copy(pw, resp.Body)
			resp.Body.Close()
		}
		if err != nil {
			c.fail(err)
			pw.CloseWithError(err)
			return
		}
	}
}

// pushLoop sends whatever has been written, one push at a time; pushers
// such loops keep that many pushes in flight. No push goes past the
// server's window: should one push be slow, the next ones wait for it.
func (c *clientConn) pushLoop() {
	for {
		c.mu.Lock()
		for (len(c.wbuf) == 0 || c.seq-c.low >= window) && c.err == nil {
			c.cond.Wait()
		}
		if c.err != nil {
			c.mu.Unlock()
			return
		}
		n := min(len(c.wbuf), maxPush, c.limit/pushers)
		body, seq := bytes.Clone(c.wbuf[:n]), c.seq
		c.wbuf = append(c.wbuf[:0], c.wbuf[n:]...)
		c.seq++
		c.sent += n
		start := time.Now()
		c.starts[seq] = start
		c.mu.Unlock()
		resp, err := c.post(kindPush, seq, body)
		if err != nil {
			c.fail(err)
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		c.answered(seq, n, start, time.Since(start))
	}
}

func (c *clientConn) answered(seq uint32, n int, start time.Time, took time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent -= n
	if c.fastest == 0 || took < c.fastest {
		c.fastest = took
	}
	if !start.Before(c.changed) { // it tells something about the current limit
		switch longer := took - c.fastest; {
		case longer > slowPush && c.limit > minUnanswered:
			c.setLimit(c.limit / 2)
		case longer < fastPush && c.full && c.limit < maxUnanswered:
			c.setLimit(c.limit * 2)
		}
	}
	c.acks[seq] = true
	delete(c.starts, seq)
	for c.acks[c.low] {
		delete(c.acks, c.low)
		c.low++
	}
	c.cond.Broadcast()
}

func (c *clientConn) setLimit(limit int) {
	c.limit, c.full, c.changed = limit, false, time.Now()
}

func (c *clientConn) fail(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
		c.cancel()
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

func (c *clientConn) Read(p []byte) (int, error) { return c.pr.Read(p) }

// Write queues p for the pushers, waiting while too much is unanswered.
func (c *clientConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.wbuf)+c.sent >= c.limit && c.err == nil {
		c.full = true
		c.cond.Wait()
	}
	if c.err != nil {
		return 0, c.err
	}
	c.wbuf = append(c.wbuf, p...)
	c.cond.Broadcast() // pushers and writers share the cond
	return len(p), nil
}

// Unacknowledged returns for how long the server has owed the answer to a push.
func (c *clientConn) Unacknowledged() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if start, ok := c.starts[c.low]; ok {
		return time.Since(start)
	}
	return 0
}

func (c *clientConn) Close() error {
	c.fail(net.ErrClosed)
	c.pr.Close()
	// The path may have died. The next conn would get the idle HTTP connections over it, and
	// wait for answers that never come.
	c.d.hc.CloseIdleConnections()
	return nil
}

// LocalAddr returns the address of the connection that carries the
// downstream, as far as it is known: over HTTP/2 there is but one.
func (c *clientConn) LocalAddr() net.Addr {
	for _, v := range []*atomic.Value{&c.local, &c.d.local} {
		if a, ok := v.Load().(localAddr); ok && a.Addr != nil {
			return a.Addr
		}
	}
	return addr("httpht")
}

func (c *clientConn) RemoteAddr() net.Addr               { return addr(c.d.url) }
func (c *clientConn) SetDeadline(t time.Time) error      { return nil }
func (c *clientConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *clientConn) SetWriteDeadline(t time.Time) error { return nil }

// Close closes the connections the dialer keeps idle, and over HTTP/3 the
// QUIC connection.
func (d *Dialer) Close() error {
	d.hc.CloseIdleConnections()
	if c, ok := d.hc.Transport.(io.Closer); ok {
		return c.Close()
	}
	return nil
}
