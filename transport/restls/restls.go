package restls

import (
	"context"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/net/deadline"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/ntp"

	tls "github.com/metacubex/restls-client-go"
)

const (
	Mode string = "restls"
)

type Restls struct {
	*tls.UConn
	raw *rawConn

	writeDeadline deadline.PipeDeadline
	closeOnce     sync.Once
	closed        chan struct{}
}

// maxHeldBack is how much a script can hold back while it waits for the server.
const maxHeldBack = 1 << 20

// rawConn notes when the held back data is on its way.
type rawConn struct {
	net.Conn
	heldBack atomic.Int64  // written to the Restls after the last write of this
	written  chan struct{} // gets a value after each write
}

func (c *rawConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.heldBack.Store(0)
	select {
	case c.written <- struct{}{}:
	default:
	}
	return n, err
}

func (c *rawConn) Upstream() any { return c.Conn }

// Write waits if too much is held back already. Without a limit, an upload would fill up
// the memory when the server does not answer.
func (r *Restls) Write(p []byte) (int, error) {
	for r.raw.heldBack.Load() >= maxHeldBack {
		select {
		case <-r.raw.written:
		case <-r.closed:
			return 0, net.ErrClosed
		case <-r.writeDeadline.Wait():
			return 0, os.ErrDeadlineExceeded
		}
	}
	r.raw.heldBack.Add(int64(len(p)))
	return r.UConn.Write(p)
}

func (r *Restls) Close() error {
	r.closeOnce.Do(func() { close(r.closed) })
	return r.UConn.Close()
}

func (r *Restls) SetDeadline(t time.Time) error {
	r.writeDeadline.Set(t)
	return r.UConn.SetDeadline(t)
}

func (r *Restls) SetWriteDeadline(t time.Time) error {
	r.writeDeadline.Set(t)
	return r.UConn.SetWriteDeadline(t)
}

func (r *Restls) Upstream() any {
	return r.raw
}

type Config = tls.Config

func NewRestlsConfig(serverName, password, versionHint, restlsScript, clientID string) (*Config, error) {
	config, err := tls.NewRestlsConfig(serverName, password, versionHint, restlsScript, clientID)
	if err != nil {
		return nil, err
	}
	config.RootCAs = ca.GetCertPool()
	config.Time = ntp.Now
	return config, nil
}

type ServerConfig = tls.RestlsServerConfig

var Server = tls.RestlsServer

func SetFingerprint(config *Config, fingerprint string, nameCertVerify string) (err error) {
	verifier, err := ca.NewFingerprintVerifier(fingerprint, ntp.Now)
	if err != nil {
		return err
	}
	config.InsecureSkipVerify = true
	config.VerifyConnection = func(state tls.ConnectionState) error {
		serverName := state.ServerName
		if nameCertVerify != "" {
			serverName = nameCertVerify
		}
		return verifier(state.PeerCertificates, serverName)
	}
	return nil
}

func SetNameCertVerify(config *Config, dnsName string) {
	verifier := ca.NewNameCertVerifier(dnsName, config.RootCAs, config.Time)
	config.InsecureSkipVerify = true
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return verifier(state.PeerCertificates)
	}
}

// NewRestls return a Restls Connection
func NewRestls(ctx context.Context, conn net.Conn, config *Config) (net.Conn, error) {
	clientHellowID := tls.HelloChrome_Auto
	if config != nil {
		clientIDPtr := config.ClientID.Load()
		if clientIDPtr != nil {
			clientHellowID = *clientIDPtr
		}
		config = config.Clone() // avoid race condition in HandshakeContext
	}
	raw := &rawConn{Conn: conn, written: make(chan struct{}, 1)}
	restls := &Restls{
		UConn:         tls.UClient(raw, config, clientHellowID),
		raw:           raw,
		writeDeadline: deadline.MakePipeDeadline(),
		closed:        make(chan struct{}),
	}
	if err := restls.HandshakeContext(ctx); err != nil {
		return nil, err
	}

	return restls, nil
}
