package dns

import (
	"context"
	"io"
	"net"
	"net/netip"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func answerDoH(w http.ResponseWriter, r *http.Request) {
	m := &D.Msg{}
	m.SetQuestion("example.com.", D.TypeA)
	m.Id = 0
	m.Response = true
	b, _ := m.Pack()
	_, _ = w.Write(b)
}

func queryDoH(t *testing.T, c dnsClient) {
	t.Helper()
	m := &D.Msg{}
	m.SetQuestion("example.com.", D.TypeA)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.ExchangeContext(ctx, m)
	require.NoError(t, err)
	require.Equal(t, m.Id, res.Id)
}

// The first connection is accepted and then never answered, as on a path that
// died: the queries must not wait for it.
func TestDoHStuckDial(t *testing.T) {
	for _, h2 := range []bool{true, false} {
		var proto atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proto.Store(int32(r.ProtoMajor))
			answerDoH(w, r)
		}))
		srv.EnableHTTP2 = h2
		srv.StartTLS()
		defer srv.Close()

		front, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer front.Close()
		var conns atomic.Int32
		go func() {
			for {
				c, err := front.Accept()
				if err != nil {
					return
				}
				if conns.Add(1) == 1 {
					defer c.Close()
					continue
				}
				up, err := net.Dial("tcp", srv.Listener.Addr().String())
				if err != nil {
					_ = c.Close()
					continue
				}
				go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
				go func() { _, _ = io.Copy(c, up); _ = c.Close() }()
			}
		}()

		c := newDoHClient("https://"+front.Addr().String()+"/dns-query", nil, false, map[string]string{"skip-cert-verify": "true"}, nil, "")
		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); queryDoH(t, c) }()
		}
		wg.Wait()
		require.Less(t, time.Since(start), 3*time.Second)
		if h2 {
			require.EqualValues(t, 2, proto.Load())
		} else {
			require.EqualValues(t, 1, proto.Load())
		}
		_ = c.(*dnsOverHTTPS).Close()
	}
}

// A server may redirect to another host, which must then be the one dialed.
func TestDoHRedirect(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(answerDoH))
	defer target.Close()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.String(), http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	_, err = netip.ParseAddrPort(u.Host)
	require.NoError(t, err)

	c := newDoHClient(srv.URL+"/dns-query", nil, false, map[string]string{"skip-cert-verify": "true"}, nil, "")
	defer c.(*dnsOverHTTPS).Close()
	queryDoH(t, c)
}
