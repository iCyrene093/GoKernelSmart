package vmess

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"

	"github.com/metacubex/mihomo/common/httputils"
	N "github.com/metacubex/mihomo/common/net"

	"github.com/metacubex/http"
	"github.com/metacubex/randv2"
)

type h2Conn struct {
	net.Conn
	client  *http.ClientConn
	cfg     *H2Config
	preader *httputils.UploadReader
	pwriter *httputils.UploadWriter

	mu  sync.Mutex // both the reader and the writer may be the first one
	res *http.Response
}

type H2Config struct {
	Hosts []string
	Path  string
}

func (hc *h2Conn) establishConn() (io.Reader, error) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	if hc.res != nil {
		return hc.res.Body, nil
	}

	if len(hc.cfg.Hosts) == 0 {
		return nil, errors.New("hosts is empty")
	}
	host := hc.cfg.Hosts[randv2.IntN(len(hc.cfg.Hosts))]
	path := hc.cfg.Path
	// TODO: connect use VMess Host instead of H2 Host
	req := http.Request{
		Method: "PUT",
		Host:   host,
		URL: &url.URL{
			Scheme: "https",
			Host:   host,
			Path:   path,
		},
		Proto:      "HTTP/2",
		ProtoMajor: 2,
		ProtoMinor: 0,
		Body:       hc.preader,
		Header: map[string][]string{
			"Accept-Encoding": {"identity"},
		},
	}

	// it will be close at :  `func (hc *h2Conn) Close() error`
	res, err := hc.client.RoundTrip(&req)
	if err != nil {
		return nil, err
	}
	hc.res = res
	return res.Body, nil
}

// Read implements net.Conn.Read()
func (hc *h2Conn) Read(b []byte) (int, error) {
	body, err := hc.establishConn()
	if err != nil {
		return 0, err
	}
	return body.Read(b)
}

// Write implements io.Writer.
func (hc *h2Conn) Write(b []byte) (int, error) {
	if _, err := hc.establishConn(); err != nil {
		return 0, err
	}
	return hc.pwriter.Write(b)
}

func (hc *h2Conn) Close() error {
	_ = hc.pwriter.Close()
	return hc.Conn.Close()
}

func StreamH2Conn(ctx context.Context, conn net.Conn, cfg *H2Config) (_ net.Conn, err error) {
	if ctx.Done() != nil {
		done := N.SetupContextForConn(ctx, conn)
		defer done(&err)
	}

	// use h2c mode to disallow the net/http fallback to http1.1
	//
	// Note that this usage is only applicable to our own net/http fork.
	// The standard library also needs to mask the tls.Conn type for the conn returned by DialTLSContext,
	// see: https://github.com/golang/go/issues/79293#issuecomment-4426393534
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return conn, nil
		},
		Protocols: protocols,
	}

	clientConn, err := transport.NewClientConn(ctx, "https", ":0")
	if err != nil {
		return nil, err
	}

	preader, pwriter := httputils.NewUploadPipe()
	return &h2Conn{
		Conn:    conn,
		client:  clientConn,
		cfg:     cfg,
		preader: preader,
		pwriter: pwriter,
	}, nil
}
