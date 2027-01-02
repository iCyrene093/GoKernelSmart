package httputils

import (
	"errors"
	"io"
	"sync"

	"github.com/metacubex/http"
)

// maxRepeat is how much of an upload is kept to send it again. What a server refuses got
// there within about a round trip, and it takes only some 64 KiB before it answers.
const maxRepeat = 64 << 10

var errNotRepeatable = errors.New("too much of the request body was sent to send it again")

// NewUploadPipe is for unknown-length request bodies read directly by a
// transport that writes each chunk synchronously before reading the next.
//
// It works like io.Pipe, but a write also waits for the transport's next body read. This
// does not guarantee peer delivery or prevent a reset from discarding queued data.
func NewUploadPipe() (*UploadReader, *UploadWriter) {
	p := &uploadPipe{}
	p.cond.L = &p.mu
	return &UploadReader{p}, &UploadWriter{p}
}

// RoundTripUpload is rt.RoundTrip for a request with an UploadReader as its body.
//
// A server may refuse a request that was already on its way: a GOAWAY frame names the last
// one that it handles. Reverse proxies send it regularly, like nginx after each 1000 requests
// of a connection. The transport repeats such a request on another connection, but only when
// it can get the body again. So that is kept until the server answered.
func RoundTripUpload(rt http.RoundTripper, req *http.Request) (*http.Response, error) {
	reader, ok := req.Body.(*UploadReader)
	if !ok {
		return rt.RoundTrip(req)
	}
	switch req.Method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, "QUERY":
		// The transport would also repeat these when the server may have handled them.
		return rt.RoundTrip(req)
	}
	p := reader.pipe
	body, err := p.repeat()
	if err != nil {
		return nil, err
	}
	repeatable := *req
	repeatable.Body = body
	repeatable.GetBody = p.repeat
	resp, err := rt.RoundTrip(&repeatable)
	p.answered(err)
	return resp, err
}

type uploadPipe struct {
	writing sync.Mutex // held by the writer

	mu         sync.Mutex
	cond       sync.Cond
	data       []byte // what is left of the current write
	taken      bool   // the last of it was read, but the transport did not return for more
	rerr, werr error  // set when the end was closed

	// Used by RoundTripUpload. The pipe stays open while the body may be needed again,
	// even if the transport closed it.
	attempt *uploadAttempt
	keep    bool   // the server did not answer yet, and sent has all that was read
	sent    []byte // what was read so far
}

func (p *uploadPipe) closed() bool {
	return p.rerr != nil || p.werr != nil
}

func (p *uploadPipe) closeReader(err error) {
	if err == nil {
		err = io.ErrClosedPipe
	}
	if p.rerr == nil {
		p.rerr = err
	}
	p.cond.Broadcast()
}

func (p *uploadPipe) read(attempt *uploadAttempt, b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if attempt != nil && !attempt.closed {
		if n := copy(b, attempt.again); n > 0 {
			if attempt.again = attempt.again[n:]; len(attempt.again) == 0 {
				attempt.again = nil
			}
			return n, nil
		}
	}
	if p.taken && (attempt == nil || !attempt.closed) {
		p.taken = false
		p.cond.Broadcast()
	}
	for {
		switch {
		case attempt != nil && attempt.closed, p.rerr != nil:
			return 0, io.ErrClosedPipe
		case p.werr != nil:
			return 0, p.werr
		case len(p.data) > 0:
			n := copy(b, p.data)
			if p.keep {
				if len(p.sent)+n <= maxRepeat {
					p.sent = append(p.sent, b[:n]...)
				} else {
					p.keep, p.sent = false, nil
				}
			}
			p.data = p.data[n:]
			if len(p.data) == 0 {
				p.taken = true
				p.cond.Broadcast()
			}
			return n, nil
		}
		p.cond.Wait()
	}
}

// repeat returns the body from its start.
func (p *uploadPipe) repeat() (io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.attempt == nil {
		p.keep = true
	} else if !p.keep {
		return nil, errNotRepeatable
	} else {
		p.attempt.closed = true
		p.cond.Broadcast()
	}
	p.attempt = &uploadAttempt{pipe: p, again: p.sent}
	return p.attempt, nil
}

// answered is called after the last attempt.
func (p *uploadPipe) answered(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keep, p.sent = false, nil
	if err != nil || p.attempt.closed {
		p.closeReader(err)
	}
}

// uploadAttempt is the body of one of the requests that RoundTripUpload may need.
type uploadAttempt struct {
	pipe   *uploadPipe
	again  []byte // sent before, but not by this one
	closed bool
}

func (a *uploadAttempt) Read(b []byte) (int, error) {
	return a.pipe.read(a, b)
}

func (a *uploadAttempt) Close() error {
	a.pipe.mu.Lock()
	defer a.pipe.mu.Unlock()
	a.closed = true
	if !a.pipe.keep && a.pipe.attempt == a {
		a.pipe.closeReader(nil)
	}
	a.pipe.cond.Broadcast()
	return nil
}

// UploadReader is the end of the pipe for the transport.
type UploadReader struct {
	pipe *uploadPipe
}

func (r *UploadReader) Read(b []byte) (int, error) {
	return r.pipe.read(nil, b)
}

func (r *UploadReader) Close() error {
	return r.CloseWithError(nil)
}

// CloseWithError makes writes fail with err.
func (r *UploadReader) CloseWithError(err error) error {
	r.pipe.mu.Lock()
	defer r.pipe.mu.Unlock()
	r.pipe.closeReader(err)
	return nil
}

type UploadWriter struct {
	pipe *uploadPipe
}

func (w *UploadWriter) Write(b []byte) (int, error) {
	p := w.pipe
	p.writing.Lock()
	defer p.writing.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.data = b
	p.cond.Broadcast()
	for len(p.data) > 0 && !p.closed() {
		p.cond.Wait()
	}
	n := len(b) - len(p.data)
	p.data = nil
	if p.closed() && (n < len(b) || n == 0) {
		if p.werr == nil {
			return n, p.rerr
		}
		return n, io.ErrClosedPipe
	}
	for p.taken && !p.closed() {
		p.cond.Wait()
	}
	return n, nil
}

func (w *UploadWriter) Close() error {
	return w.CloseWithError(nil)
}

// CloseWithError makes reads fail with err, or io.EOF if it is nil.
func (w *UploadWriter) CloseWithError(err error) error {
	if err == nil {
		err = io.EOF
	}
	w.pipe.mu.Lock()
	defer w.pipe.mu.Unlock()
	if w.pipe.werr == nil {
		w.pipe.werr = err
	}
	w.pipe.cond.Broadcast()
	return nil
}
