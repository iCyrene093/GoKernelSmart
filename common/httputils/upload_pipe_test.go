package httputils

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/http2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUploadPipe(t *testing.T) {
	r, w := NewUploadPipe()
	data := bytes.Repeat([]byte("0123456789"), 1000)
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		_, err := io.CopyBuffer(struct{ io.Writer }{&got}, r, make([]byte, 999))
		done <- err
	}()
	n, err := w.Write(data)
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.NoError(t, w.Close())
	require.NoError(t, <-done)
	require.Equal(t, data, got.Bytes())

	_, err = w.Write(data)
	require.ErrorIs(t, err, io.ErrClosedPipe)

	r, w = NewUploadPipe()
	wrong := errors.New("wrong")
	time.AfterFunc(10*time.Millisecond, func() { _ = r.CloseWithError(wrong) })
	_, err = w.Write(data)
	require.ErrorIs(t, err, wrong)
	_, err = r.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

// A write must wait until the transport has sent the data, which it has when it reads again.
func TestUploadPipeWaitsForNextRead(t *testing.T) {
	r, w := NewUploadPipe()
	written := make(chan struct{})
	go func() {
		_, _ = w.Write([]byte("x"))
		close(written)
	}()
	_, err := r.Read(make([]byte, 10))
	require.NoError(t, err)
	select {
	case <-written:
		t.Fatal("returned too early")
	case <-time.After(20 * time.Millisecond):
	}
	go func() { _, _ = r.Read(make([]byte, 10)) }()
	<-written
	_ = w.Close()
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRoundTripUploadLimit(t *testing.T) {
	r, w := NewUploadPipe()
	req, err := http.NewRequest(http.MethodPost, "https://a/", r)
	require.NoError(t, err)
	wrote := make(chan error, 1)
	go func() {
		for {
			if _, err := w.Write(make([]byte, 1000)); err != nil {
				wrote <- err
				return
			}
		}
	}()
	lost := errors.New("lost")
	_, err = RoundTripUpload(roundTripper(func(req *http.Request) (*http.Response, error) {
		for _, size := range []int{1000, maxRepeat - 2000} { // the same twice, and then again with more
			_, err := io.ReadFull(req.Body, make([]byte, size))
			assert.NoError(t, err)
			assert.NoError(t, req.Body.Close())
			_, err = req.Body.Read(make([]byte, 1))
			assert.ErrorIs(t, err, io.ErrClosedPipe)
			req.Body, err = req.GetBody()
			assert.NoError(t, err)
		}
		_, err := io.ReadFull(req.Body, make([]byte, maxRepeat+1))
		assert.NoError(t, err)
		assert.NoError(t, req.Body.Close())
		_, err = req.GetBody()
		assert.Error(t, err)
		return nil, lost
	}), req)
	require.ErrorIs(t, err, lost)
	require.Error(t, <-wrote)
}

// A reverse proxy announces that it handles no more requests on a connection while the client
// already sent another one.
func TestRoundTripUploadRefused(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	echo := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first := make([]byte, 5)
		_, _ = io.ReadFull(r.Body, first)
		_, _ = w.Write(first)
		_ = http.NewResponseController(w).Flush()
		_, _ = io.Copy(flushWriter{w}, r.Body)
	}), Protocols: new(http.Protocols)}
	echo.Protocols.SetUnencryptedHTTP2(true)
	defer echo.Close()

	go func() {
		conn, err := listener.Accept()
		if !assert.NoError(t, err) {
			return
		}
		go func() { _ = echo.Serve(listener) }()
		refuse(t, conn)
	}()

	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols, DialTLSContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, network, listener.Addr().String())
	}}
	defer CloseTransport(transport)

	r, w := NewUploadPipe()
	req, err := http.NewRequest(http.MethodPost, "https://a/", r)
	require.NoError(t, err)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, s := range []string{"hello", " wor", "ld"} {
			_, err := w.Write([]byte(s))
			assert.NoError(t, err)
		}
		_ = w.Close()
	}()
	resp, err := RoundTripUpload(transport, req)
	require.NoError(t, err)
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "hello world", string(got))
	wg.Wait()
}

type flushWriter struct{ http.ResponseWriter }

func (w flushWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	_ = http.NewResponseController(w.ResponseWriter).Flush()
	return n, err
}

// refuse lets the client open a stream and send data, then tells that it was too late for it.
func refuse(t *testing.T, conn net.Conn) {
	defer conn.Close()
	_, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface)))
	assert.NoError(t, err)
	framer := http2.NewFramer(conn, conn)
	assert.NoError(t, framer.WriteSettings())
	refused := false
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			break
		}
		if _, ok := frame.(*http2.DataFrame); ok && !refused {
			refused = true
			assert.NoError(t, framer.WriteGoAway(0, http2.ErrCodeNo, nil))
		}
	}
	assert.True(t, refused)
}

func BenchmarkUploadPipe(b *testing.B) {
	r, w := NewUploadPipe()
	go func() {
		buf := make([]byte, 16384)
		for {
			if _, err := r.Read(buf); err != nil {
				return
			}
		}
	}()
	data := make([]byte, 16384)
	b.SetBytes(int64(len(data)))
	for i := 0; i < b.N; i++ {
		_, _ = w.Write(data)
	}
	_ = w.Close()
}
