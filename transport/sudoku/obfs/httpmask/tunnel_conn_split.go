package httpmask

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
	"github.com/metacubex/mihomo/common/pool"
)

var splitRequestTimeout = 20 * time.Second

const (
	splitMaxRequestTimeout = time.Minute

	splitFlushInterval = 5 * time.Millisecond
	splitMinBackoff    = 10 * time.Millisecond
	splitMaxBackoff    = 250 * time.Millisecond

	streamMaxBatchBytes  = 256 * 1024
	streamPullChunkBytes = 32 * 1024
	// A chunk at least this full is queued as the pooled buffer it was read into; smaller ones are copied out so a
	// full queue of tiny payloads does not pin 32KiB each.
	streamPullHandoverMinBytes = streamPullChunkBytes / 2
	streamPullIdleBackoff      = 25 * time.Millisecond

	pollMaxBatchBytes = 64 * 1024
	pollMaxLineBytes  = 16 * 1024

	// A batch is sent as a whole before the next one. On a slow path, large ones would
	// hold up everything else for long, or time out and start all over.
	splitMinBatchBytes  = 16 * 1024
	splitFirstBatch     = 64 * 1024
	splitSlowUploadTime = time.Second
	splitFastUploadTime = splitSlowUploadTime / 4

	// A batch is sent up to this many times at once, see postBatch.
	splitMaxPosts = 3
)

// pullIdleTimeout is how long nothing may arrive on a pull. The server ends an idle one after
// 10 seconds, so the path is dead by then. As a pull sends nothing, TCP wouldn't notice.
// What was on the way is lost with a pull, so this must not happen on a path that is only slow.
var pullIdleTimeout = time.Minute

// uploadPatience is the least time to wait for an answer before a batch is sent once more,
// over another connection. See postBatch.
var uploadPatience = time.Second

// idleReader calls stop when a single read takes too long, but not when its user does.
type idleReader struct {
	io.Reader
	timer *time.Timer
}

func newIdleReader(r io.Reader, stop func()) *idleReader {
	timer := time.AfterFunc(pullIdleTimeout, stop)
	timer.Stop()
	return &idleReader{Reader: r, timer: timer}
}

func (r *idleReader) Read(b []byte) (int, error) {
	r.timer.Reset(pullIdleTimeout)
	defer r.timer.Stop()
	return r.Reader.Read(b)
}

var errSplitClosed = errors.New("split tunnel closed")

// splitCodec holds what differs between stream (raw octet bodies) and poll (base64 text lines).
type splitCodec struct {
	mode              TunnelMode
	uploadContentType string
	maxBatchBytes     int           // raw payload bytes per upload request
	maxLineBytes      int           // raw payload bytes per encoded upload line
	pullIdleBackoff   time.Duration // pause before pulling again after a response without data

	encodedLen    func(rawLen int) int
	appendEncoded func(dst, raw []byte) []byte
	// readPull hands every decoded downlink payload to deliver until the body ends; a false deliver aborts with errSplitClosed.
	readPull func(body io.Reader, deliver func([]byte) bool) (readAny bool, err error)
}

var splitStreamCodec = splitCodec{
	mode:              TunnelModeStream,
	uploadContentType: "application/octet-stream",
	maxBatchBytes:     streamMaxBatchBytes,
	maxLineBytes:      math.MaxInt,
	pullIdleBackoff:   streamPullIdleBackoff,
	encodedLen:        func(rawLen int) int { return rawLen },
	appendEncoded:     func(dst, raw []byte) []byte { return append(dst, raw...) },
	readPull:          readStreamPull,
}

var splitPollCodec = splitCodec{
	mode:              TunnelModePoll,
	uploadContentType: "text/plain",
	maxBatchBytes:     pollMaxBatchBytes,
	maxLineBytes:      pollMaxLineBytes,
	encodedLen:        func(rawLen int) int { return base64.StdEncoding.EncodedLen(rawLen) + 1 },
	appendEncoded:     appendBase64Line,
	readPull:          readPollPull,
}

func appendBase64Line(dst, raw []byte) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, base64.StdEncoding.EncodedLen(len(raw)))...)
	base64.StdEncoding.Encode(dst[start:], raw)
	return append(dst, '\n')
}

func readStreamPull(body io.Reader, deliver func([]byte) bool) (readAny bool, err error) {
	buf := pool.Get(streamPullChunkBytes)
	defer func() { _ = pool.Put(buf) }()
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			readAny = true
			var payload []byte
			if n >= streamPullHandoverMinBytes {
				// Mostly full: the reader takes the buffer itself, which saves a copy; queuedConn returns it to the pool.
				payload = buf[:n]
				buf = pool.Get(streamPullChunkBytes)
			} else {
				payload = append([]byte(nil), buf[:n]...)
			}
			if !deliver(payload) {
				return readAny, errSplitClosed
			}
		}
		if errors.Is(rerr, io.EOF) {
			return readAny, nil
		}
		if rerr != nil {
			return readAny, rerr
		}
	}
}

func readPollPull(body io.Reader, deliver func([]byte) bool) (readAny bool, err error) {
	scanner := bufio.NewScanner(body)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		payload := make([]byte, base64.StdEncoding.DecodedLen(len(line)))
		n, derr := base64.StdEncoding.Decode(payload, line)
		if derr != nil {
			return readAny, fmt.Errorf("decode: %w", derr)
		}
		readAny = true
		if !deliver(payload[:n]) {
			return readAny, errSplitClosed
		}
	}
	return readAny, scanner.Err()
}

// splitConn is the client end of a stream or poll session: uploads leave as POST batches, the downlink
// arrives on a long-running GET, and queuedConn bridges both to a net.Conn.
type splitConn struct {
	queuedConn
	quota     writeQuota
	codec     *splitCodec
	readiness *tunnelReadiness

	ctx    context.Context
	cancel context.CancelFunc

	client     *http.Client
	dialer     *preconnectDialer
	owner      *tunnelHTTPTransport
	pushURL    string
	pullURL    string
	finURL     string
	closeURL   string
	headerHost string
	uploadSeq  atomic.Uint64
	local      atomic.Value // the connAddr of the connection that the last pull took
}

func dialStream(ctx context.Context, serverAddress string, opts TunnelDialOptions) (net.Conn, error) {
	// "stream" mode uses split-stream to stay CDN-friendly by default.
	return dialSplit(ctx, serverAddress, opts, &splitStreamCodec)
}

func dialPoll(ctx context.Context, serverAddress string, opts TunnelDialOptions) (net.Conn, error) {
	return dialSplit(ctx, serverAddress, opts, &splitPollCodec)
}

func dialSplit(ctx context.Context, serverAddress string, opts TunnelDialOptions, codec *splitCodec) (net.Conn, error) {
	info, err := dialSession(ctx, serverAddress, opts, codec.mode)
	if err != nil {
		return nil, err
	}
	return newSplitConn(info, opts, codec)
}

func dialStreamWithClient(ctx context.Context, client *http.Client, dialer *preconnectDialer, target httpClientTarget, opts TunnelDialOptions) (net.Conn, error) {
	return dialSplitWithClient(ctx, client, dialer, target, opts, &splitStreamCodec)
}

func dialPollWithClient(ctx context.Context, client *http.Client, dialer *preconnectDialer, target httpClientTarget, opts TunnelDialOptions) (net.Conn, error) {
	return dialSplitWithClient(ctx, client, dialer, target, opts, &splitPollCodec)
}

func dialSplitWithClient(ctx context.Context, client *http.Client, dialer *preconnectDialer, target httpClientTarget, opts TunnelDialOptions, codec *splitCodec) (net.Conn, error) {
	info, err := dialSessionWithClient(ctx, client, dialer, target, codec.mode, opts, sessionPreconnectCount())
	if err != nil {
		return nil, err
	}
	return newSplitConn(info, opts, codec)
}

func newSplitConn(info *sessionDialInfo, opts TunnelDialOptions, codec *splitCodec) (net.Conn, error) {
	connCtx, cancel := context.WithCancel(context.Background())
	c := &splitConn{
		queuedConn: newQueuedConn(),
		quota:      writeQuota{limit: splitFirstBatch},
		codec:      codec,
		readiness:  newTunnelReadiness(),
		ctx:        connCtx,
		cancel:     cancel,
		client:     info.client,
		dialer:     info.dialer,
		owner:      info.owner,
		pushURL:    info.pushURL,
		pullURL:    info.pullURL,
		finURL:     info.finURL,
		closeURL:   info.closeURL,
		headerHost: info.headerHost,
	}

	go c.pullLoop()
	go c.pushLoop()
	outConn := net.Conn(c)
	if opts.EarlyHandshake != nil && opts.EarlyHandshake.WrapConn != nil && (opts.EarlyHandshake.Ready == nil || opts.EarlyHandshake.Ready()) {
		upgraded, err := opts.EarlyHandshake.WrapConn(c)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		if upgraded != nil {
			outConn = upgraded
		}
		return wrapReadyTunnelConn(outConn, c.waitReady), nil
	}
	if opts.Upgrade != nil {
		upgraded, err := opts.Upgrade(c)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		if upgraded != nil {
			outConn = upgraded
		}
	}
	return wrapReadyTunnelConn(outConn, c.waitReady), nil
}

func (c *splitConn) Write(b []byte) (int, error) {
	if !c.quota.take(len(b), c.closed) {
		return 0, c.closedErr()
	}
	n, err := c.queuedConn.Write(b)
	if n < len(b) { // nothing was queued
		c.quota.give(len(b))
	}
	return n, err
}

// LocalAddr returns the address of the connection that carries the downlink. Without it
// the conn would not be closed when the host loses that address, but wait for the pull,
// which nothing can answer anymore, to time out. Over HTTP/2 there is but one connection.
func (c *splitConn) LocalAddr() net.Addr {
	if local, ok := c.local.Load().(connAddr); ok && local.Addr != nil {
		return local.Addr
	}
	if c.dialer != nil {
		if local, ok := c.dialer.local.Load().(connAddr); ok && local.Addr != nil {
			return local.Addr
		}
	}
	return c.queuedConn.LocalAddr()
}

func (c *splitConn) Close() error {
	return c.closeWithError(io.ErrClosedPipe)
}

func (c *splitConn) closeWithError(err error) error {
	_ = c.queuedConn.closeWithError(err)
	c.cancel()
	bestEffortCloseSession(c.client, c.closeURL, c.headerHost, c.codec.mode)
	c.owner.close()
	return nil
}

func (c *splitConn) waitReady(ctx context.Context) error {
	return c.readiness.wait(ctx, c.closed, c.closedErr)
}

func (c *splitConn) deliver(payload []byte) bool {
	select {
	case c.rxc <- payload:
		return true
	case <-c.closed:
		return false
	}
}

type pullOutcome int

const (
	pullAgain pullOutcome = iota // the long-poll ended healthily
	pullRetry                    // transient failure: back off, then pull again
	pullStop                     // conn closed or downlink finished
)

func (c *splitConn) pullLoop() {
	backoff := splitMinBackoff
	for {
		select {
		case <-c.closed:
			return
		default:
		}

		outcome, readAny := c.pullOnce()
		switch outcome {
		case pullStop:
			return
		case pullRetry:
			if err := waitRetry(c.closed, c.closedErr, backoff); err != nil {
				return
			}
			backoff = nextBackoff(backoff, splitMinBackoff, splitMaxBackoff)
		case pullAgain:
			backoff = splitMinBackoff
			if !readAny && c.codec.pullIdleBackoff > 0 {
				// Avoid a tight loop when the server answered immediately with an empty body.
				select {
				case <-time.After(c.codec.pullIdleBackoff):
				case <-c.closed:
					return
				}
			}
		}
	}
}

// pullOnce runs one downlink GET. Fatal failures close the conn before returning pullStop.
func (c *splitConn) pullOnce() (outcome pullOutcome, readAny bool) {
	mode := c.codec.mode
	// The server ends an idle pull after PullReadTimeout. A fixed client
	// lifetime would instead cancel healthy continuous downloads mid-stream.
	reqCtx, cancel := context.WithCancel(c.ctx)
	defer cancel()

	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { // not called over HTTP/2
		c.local.Store(connAddr{info.Conn.LocalAddr()})
	}}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(reqCtx, trace), http.MethodGet, c.pullURL, nil)
	if err != nil {
		_ = c.closeWithError(err)
		return pullStop, false
	}
	req.Host = c.headerHost
	applyTunnelHeaders(req.Header, c.headerHost, mode)

	answer := time.AfterFunc(splitRequestTimeout, cancel)
	resp, err := c.client.Do(req)
	if !answer.Stop() && c.ctx.Err() == nil { // also when it arrived just now, its body can't be read
		if err == nil {
			_ = resp.Body.Close()
		}
		err = os.ErrDeadlineExceeded
	}
	if err != nil {
		if isDialError(err) || isRetryableHTTPTransportError(err) {
			closeIdleConnections(c.client)
			return pullRetry, false
		}
		_ = c.closeWithError(fmt.Errorf("%s pull request failed: %w", mode, err))
		return pullStop, false
	}

	if resp.StatusCode != http.StatusOK {
		if isRetryableStatusCode(resp.StatusCode) {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4*1024))
			_ = resp.Body.Close()
			closeIdleConnections(c.client)
			return pullRetry, false
		}
		_ = resp.Body.Close()
		_ = c.closeWithError(fmt.Errorf("%s pull bad status: %s", mode, resp.Status))
		return pullStop, false
	}
	c.readiness.markPullReady()

	var idle atomic.Bool
	readAny, err = c.codec.readPull(newIdleReader(resp.Body, func() {
		idle.Store(true)
		cancel()
	}), c.deliver)
	_ = resp.Body.Close()
	switch {
	case errors.Is(err, errSplitClosed):
		return pullStop, readAny
	case err != nil && idle.Load():
		closeIdleConnections(c.client)
		return pullRetry, readAny
	case err == nil:
		if resp.Trailer.Get(tunnelStreamEOFHeader) == "1" {
			c.markReadEOF()
			return pullStop, readAny
		}
		return pullAgain, readAny
	case isRetryableHTTPTransportError(err):
		closeIdleConnections(c.client)
		return pullRetry, readAny
	default:
		_ = c.closeWithError(fmt.Errorf("%s pull failed: %w", mode, err))
		return pullStop, readAny
	}
}

// postBatch sends one encoded batch; the caller retries it until it succeeds or the conn closes.
//
// The server closes the connection after each answer, so that most batches take a new one. If
// its first packets are lost, TCP waits for 1, 3, 6, 12... seconds, and with it everything that
// is to be sent after the batch. So that none has to get through, another one is sent as well
// each time patience is over: the server skips a batch that it already has. The others aren't
// given up before one is answered, because servers may take what arrived of an aborted batch
// for all of it.
//
// The payload may still be read after the return if repeated is set.
func (c *splitConn) postBatch(requestURL string, payload []byte, timeout, patience time.Duration) (repeated bool, err error) {
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	results := make(chan error, splitMaxPosts)
	post := func() { results <- c.postUpload(ctx, requestURL, payload, timeout) }
	go post()
	timer := time.NewTimer(patience)
	defer timer.Stop()
	for running, posts := 1, 1; ; {
		select {
		case err = <-results:
			running--
			if err == nil || running == 0 || !isDialError(err) && !isRetryableHTTPTransportError(err) {
				return repeated, err
			}
		case <-timer.C:
			repeated = true
			running++
			go post()
			if posts++; posts < splitMaxPosts {
				timer.Reset(patience)
			}
		}
	}
}

func (c *splitConn) postUpload(ctx context.Context, requestURL string, payload []byte, timeout time.Duration) error {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, requestURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Host = c.headerHost
	applyTunnelHeaders(req.Header, c.headerHost, c.codec.mode)
	req.Header.Set("Content-Type", c.codec.uploadContentType)

	resp, err := c.client.Do(req)
	if err != nil {
		closeIdleConnections(c.client)
		if reqCtx.Err() != nil && c.ctx.Err() == nil {
			return os.ErrDeadlineExceeded // can be retried, the server skips a batch it already has
		}
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4*1024))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err = statusError(resp)
		if isRetryableHTTPTransportError(err) {
			closeIdleConnections(c.client)
		}
		return err
	}
	return nil
}

// nextBatchLimit returns the limit for batches after an upload of sent bytes that took so much
// longer than the fastest one. That one tells how long the round trips take, which a smaller
// batch wouldn't change.
func nextBatchLimit(limit, max, sent int, took time.Duration) int {
	switch {
	case took > splitSlowUploadTime:
		if limit /= 2; limit < splitMinBatchBytes {
			limit = splitMinBatchBytes
		}
	case took < splitFastUploadTime && sent > limit/2: // else there is no need for more
		if limit *= 2; limit > max {
			limit = max
		}
	}
	return limit
}

// nextUsualTime follows the median of the times: lost packets, which make some uploads take far
// longer, don't change it much.
func nextUsualTime(usual, took time.Duration) time.Duration {
	switch {
	case usual == 0:
		return took
	case took > usual+usual/4:
		return usual + usual/4
	case took < usual-usual/5:
		return usual - usual/5
	default:
		return took
	}
}

func (c *splitConn) pushLoop() {
	codec := c.codec
	var (
		buf        []byte
		pendingRaw int
		timer      = time.NewTimer(splitFlushInterval)
		timerArmed bool
		writeErr   error
		maxBatch   = splitFirstBatch
		fastest    time.Duration // upload
		usual      time.Duration // median of the recent uploads
	)
	// The timer runs only while a batch is buffered, so idle sessions never wake up.
	timer.Stop()
	defer timer.Stop()
	defer func() { c.completeWrite(writeErr) }()

	fail := func(err error) {
		writeErr = err
		_ = c.closeWithError(err)
	}
	failFlush := func(err error) { fail(fmt.Errorf("%s push flush failed: %w", codec.mode, err)) }

	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		requestURL := uploadURL(c.pushURL, c.uploadSeq.Add(1))
		attempts, reusable := 0, true
		patience := 4 * usual // so that a path that is only slow doesn't have to carry it all again
		if usual == 0 {
			patience = 3 * uploadPatience
		} else if patience < uploadPatience {
			patience = uploadPatience
		}
		start := time.Now()
		if err := retryPersistent(c.closed, c.closedErr, splitMinBackoff, splitMaxBackoff, func() error {
			attempts++
			// A slow path may need longer for a batch, which starts all over on a retry.
			timeout := splitRequestTimeout * time.Duration(attempts)
			if timeout > splitMaxRequestTimeout {
				timeout = splitMaxRequestTimeout
			}
			repeated, err := c.postBatch(requestURL, buf, timeout, patience)
			reusable = attempts == 1 && !repeated
			return err
		}); err != nil {
			return err
		}
		took := time.Since(start)
		if fastest == 0 || took < fastest {
			fastest = took
		}
		usual = nextUsualTime(usual, took)
		maxBatch = nextBatchLimit(maxBatch, codec.maxBatchBytes, pendingRaw, took-fastest)
		c.quota.setLimit(maxBatch)
		if reusable {
			buf = buf[:0]
		} else {
			// The transport goroutine of another attempt may still be reading the old batch.
			buf = nil
		}
		pendingRaw = 0
		timer.Stop()
		timerArmed = false
		c.readiness.markPushReady()
		return nil
	}

	enqueue := func(b []byte) error {
		defer c.quota.give(len(b))
		for len(b) > 0 {
			line := b
			if len(line) > codec.maxLineBytes {
				line = b[:codec.maxLineBytes]
			}
			b = b[len(line):]
			if pendingRaw+len(line) > maxBatch || len(buf)+codec.encodedLen(len(line)) > 2*codec.maxBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			buf = codec.appendEncoded(buf, line)
			pendingRaw += len(line)
		}
		return nil
	}

	for {
		select {
		case b := <-c.writeCh:
			if len(b) == 0 {
				continue
			}
			if err := enqueue(b); err != nil {
				failFlush(err)
				return
			}
			if pendingRaw >= maxBatch {
				if err := flush(); err != nil {
					failFlush(err)
					return
				}
			} else if !timerArmed {
				resetTimer(timer, splitFlushInterval)
				timerArmed = true
			}
		case <-timer.C:
			timerArmed = false
			if err := flush(); err != nil {
				failFlush(err)
				return
			}
		case <-c.writeClosed:
			// Drain any already-accepted writes so CloseWrite does not lose data.
			for drained := false; !drained; {
				select {
				case b := <-c.writeCh:
					if err := enqueue(b); err != nil {
						failFlush(err)
						return
					}
				default:
					drained = true
				}
			}
			if err := flush(); err != nil {
				failFlush(err)
				return
			}
			if err := sendSessionControl(c.client, c.finURL, c.headerHost, codec.mode); err != nil {
				fail(fmt.Errorf("%s FIN failed: %w", codec.mode, err))
			}
			return
		case <-c.closed:
			writeErr = c.closedErr()
			return
		}
	}
}
