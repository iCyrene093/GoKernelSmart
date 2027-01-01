package httpht

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

type roundTripper func(r *http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// serveEcho returns the address of a server that echoes what its connections carry, after
// edit has changed its answers.
func serveEcho(t *testing.T, edit func(w http.ResponseWriter, r *http.Request, next http.Handler)) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := NewServer("key", nil)
	web := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { edit(w, r, s) })}
	t.Cleanup(func() { _, _ = web.Close(), s.Close() })
	go web.Serve(l)
	go func() {
		for {
			c, err := s.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	return l.Addr().String()
}

func requireEcho(t *testing.T, c net.Conn, text string) {
	t.Helper()
	_, err := c.Write([]byte(text))
	require.NoError(t, err)
	got := make(chan string, 1)
	go func() {
		b := make([]byte, len(text))
		n, _ := io.ReadFull(c, b)
		got <- string(b[:n])
	}()
	select {
	case s := <-got:
		require.Equal(t, text, s)
	case <-time.After(10 * time.Second):
		t.Fatal("no echo")
	}
}

// A request that cannot be sent, as the network is changing, must not end the connection
// and with it all streams it carries.
func TestConnOutlivesFailedDials(t *testing.T) {
	address := serveEcho(t, func(w http.ResponseWriter, r *http.Request, next http.Handler) { next.ServeHTTP(w, r) })
	var down atomic.Bool
	var failed atomic.Int32
	d := NewDialer("http://a.test", "key", nil, func(ctx context.Context, network, _ string) (net.Conn, error) {
		if down.Load() {
			failed.Add(1)
			return nil, errors.New("network is unreachable")
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	})
	defer d.Close()

	down.Store(true)
	c, err := d.Dial()
	require.NoError(t, err)
	_, err = c.Read(make([]byte, 1))
	require.Error(t, err, "a server that was never reached must fail at once")
	down.Store(false)

	c, err = d.Dial()
	require.NoError(t, err)
	defer c.Close()
	requireEcho(t, c, "before")
	require.Contains(t, c.LocalAddr().String(), "127.0.0.1:")

	down.Store(true)
	failed.Store(0)
	require.Eventually(t, func() bool { // the connection of the last push is idle by then
		d.hc.CloseIdleConnections()
		_, err = c.Write([]byte("x"))
		require.NoError(t, err)
		time.Sleep(10 * time.Millisecond)
		return failed.Load() > 0
	}, 5*time.Second, 10*time.Millisecond)
	time.AfterFunc(retryDelay, func() { down.Store(false) })
	_, err = c.Write([]byte("after"))
	require.NoError(t, err)
	var got strings.Builder
	for b := make([]byte, 64); !strings.HasSuffix(got.String(), "after"); {
		n, err := c.Read(b)
		require.NoError(t, err)
		got.Write(b[:n])
	}
	require.Equal(t, "after", strings.TrimLeft(got.String(), "x"))
}

// Nothing is lost or taken twice when it is the answer that goes missing, or when a CDN
// fails for a moment.
func TestPushesAreTakenOnce(t *testing.T) {
	for name, lost := range map[string]func(resp *http.Response) (*http.Response, error){
		"no answer": func(resp *http.Response) (*http.Response, error) {
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		},
		"bad gateway": func(resp *http.Response) (*http.Response, error) {
			resp.StatusCode = http.StatusBadGateway
			return resp, nil
		},
	} {
		lost := lost
		t.Run(name, func(t *testing.T) {
			address := serveEcho(t, func(w http.ResponseWriter, r *http.Request, next http.Handler) { next.ServeHTTP(w, r) })
			d := NewDialer("http://"+address, "key", nil, nil)
			defer d.Close()
			transport := d.hc.Transport
			var pushes atomic.Int32
			d.hc.Transport = roundTripper(func(r *http.Request) (*http.Response, error) {
				resp, err := transport.RoundTrip(r)
				if err == nil && r.ContentLength > 0 && pushes.Add(1)%2 == 0 {
					return lost(resp)
				}
				return resp, err
			})
			c, err := d.Dial()
			require.NoError(t, err)
			defer c.Close()
			for _, text := range []string{"one", "two", "three", "four", strings.Repeat("five", 200<<10)} {
				requireEcho(t, c, text)
			}
		})
	}
}

// A server that no longer knows the connection ends it.
func TestForgottenConnEnds(t *testing.T) {
	var gone atomic.Bool
	address := serveEcho(t, func(w http.ResponseWriter, r *http.Request, next http.Handler) {
		if gone.Load() {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
	d := NewDialer("http://"+address, "key", nil, nil)
	defer d.Close()
	c, err := d.Dial()
	require.NoError(t, err)
	defer c.Close()
	requireEcho(t, c, "before")
	gone.Store(true)
	_, err = c.Write([]byte("after"))
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		_, err := c.Read(make([]byte, 8))
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the connection did not end")
	}
}
