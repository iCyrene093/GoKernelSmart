package outbound

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/contextutils"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/randv2"
	"github.com/metacubex/ssh"
)

type Ssh struct {
	*Base

	option *SshOption

	config *ssh.ClientConfig
	client *sharedClient[*sshClient]
}

// sshClient connects for the first stream, and again once that connection broke.
type sshClient struct {
	ssh   *Ssh
	watch *pathWatch

	mu         sync.Mutex
	client     *ssh.Client
	connecting *sshConnecting // nil unless a handshake is under way
	closed     bool

	probing atomic.Bool
}

const (
	// sshHandshakeTimeout is longer than a stream waits. The handshake takes about eight round
	// trips, and some servers look up the name of the client first, or are slow to check a
	// password. It goes on for the next stream.
	sshHandshakeTimeout = 20 * time.Second
	// maxSshHandshakes is how many go on at a time. Another one starts when there is no
	// result after C.DefaultTCPTimeout, as the path may have died meanwhile.
	maxSshHandshakes = 3
	// sshSlowOpen is how long a stream takes to open until the connection gets probed.
	sshSlowOpen = 2 * time.Second
	// sshSlowAnswer is how long a probe takes on a connection that has no use for new streams.
	// That is known before the stream gives up, so that the next one gets another connection.
	sshSlowAnswer = 2500 * time.Millisecond
)

// sshConnecting is what the streams wait for that need a connection.
type sshConnecting struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed once client or err is set
	client *ssh.Client
	err    error

	// guarded by sshClient.mu
	handshakes int
	latest     time.Time // when the last of them started
}

type SshOption struct {
	BasicOption
	Name                 string   `proxy:"name"`
	Server               string   `proxy:"server"`
	Port                 int      `proxy:"port"`
	UserName             string   `proxy:"username"`
	Password             string   `proxy:"password,omitempty"`
	PrivateKey           string   `proxy:"private-key,omitempty"`
	PrivateKeyPassphrase string   `proxy:"private-key-passphrase,omitempty"`
	HostKey              []string `proxy:"host-key,omitempty"`
	HostKeyAlgorithms    []string `proxy:"host-key-algorithms,omitempty"`
}

func (s *Ssh) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	c, err := s.client.Dial(ctx, func(client *sshClient) (net.Conn, error) {
		return client.dial(ctx, metadata.RemoteAddress())
	})
	if err != nil {
		return nil, err
	}
	return NewConn(c, s), nil
}

func (s *sshClient) dial(ctx context.Context, address string) (net.Conn, error) {
	client, err := s.connect(ctx)
	if err != nil {
		return nil, err
	}
	timer := time.AfterFunc(sshSlowOpen, func() { s.probe(client) })
	defer timer.Stop()
	c, err := client.DialContext(ctx, "tcp", address)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			s.probe(client)
		}
		return nil, err
	}
	return newSshStream(c), nil
}

// sshStream ends its reads when it is closed. Those of an SSH channel only end when the server
// confirms that, or with the whole connection, and neither comes soon when the path is dead.
type sshStream struct {
	net.Conn
	reader *io.PipeReader
}

func newSshStream(conn net.Conn) *sshStream {
	reader, writer := io.Pipe()
	go func() {
		_, err := io.Copy(writer, conn)
		_ = writer.CloseWithError(err) // EOF without one
	}()
	return &sshStream{Conn: conn, reader: reader}
}

func (s *sshStream) Read(p []byte) (int, error) { return s.reader.Read(p) }

func (s *sshStream) CloseWrite() error {
	if conn, ok := s.Conn.(interface{ CloseWrite() error }); ok {
		return conn.CloseWrite()
	}
	return s.Close()
}

func (s *sshStream) Close() error {
	_ = s.reader.Close()
	return s.Conn.Close()
}

// probe makes the server send something, which it doesn't for a stream whose destination is
// slow to answer. The shared client would take that for a dead path. If the path is dead
// indeed, the shared client uses another connection for new streams, and this one stays for
// the streams that it has: they go on when the path recovers before TCP gives up.
//
// It also does so when the answer takes long. On a slow path the server has megabytes of a
// download queued in front of it, and for all of that time no stream would open soon enough.
func (s *sshClient) probe(client *ssh.Client) {
	if !s.probing.CompareAndSwap(false, true) {
		return
	}
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		// Any reply will do, a server that does not know the request rejects it.
		_, _, _ = client.SendRequest("keepalive@openssh.com", true, nil)
	}()
	go func() {
		defer s.probing.Store(false)
		timer := time.NewTimer(sshSlowAnswer)
		defer timer.Stop()
		select {
		case <-answered:
			return
		case <-timer.C:
		}
		s.watch.clogged.Store(true)
		<-answered
		s.watch.clogged.Store(false)
	}()
}

func (s *sshClient) discard(client *ssh.Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == client {
		s.client = nil
	}
}

func (s *sshClient) connect(ctx context.Context) (*ssh.Client, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, net.ErrClosed
	}
	if s.client != nil {
		defer s.mu.Unlock()
		return s.client, nil
	}
	c := s.connecting
	if c == nil {
		c = &sshConnecting{done: make(chan struct{})}
		c.ctx, c.cancel = context.WithCancel(contextutils.WithoutCancel(ctx))
		s.connecting = c
	}
	if c.handshakes == 0 || c.handshakes < maxSshHandshakes && time.Since(c.latest) >= C.DefaultTCPTimeout {
		c.handshakes++
		c.latest = time.Now()
		go s.handshakeFor(c)
	}
	s.mu.Unlock()

	select {
	case <-c.done:
		return c.client, c.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *sshClient) handshakeFor(c *sshConnecting) {
	ctx, cancel := context.WithTimeout(c.ctx, sshHandshakeTimeout)
	defer cancel()
	client, err := s.handshake(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()
	c.handshakes--
	switch {
	case s.connecting != c: // closed, or another one was faster
		if err == nil {
			go client.Close()
		}
	case err == nil:
		s.client, c.client = client, client
		s.connectedLocked()
		go func() {
			_ = client.Wait() // wait shutdown
			_ = client.Close()
			s.discard(client)
		}()
	case c.handshakes == 0:
		c.err = err
		s.connectedLocked()
	}
}

// connectedLocked ends the wait for a connection.
func (s *sshClient) connectedLocked() {
	c := s.connecting
	s.connecting = nil
	close(c.done)
	c.cancel()
}

func (s *sshClient) handshake(ctx context.Context) (client *ssh.Client, err error) {
	dialCtx, cancel := context.WithTimeout(ctx, C.DefaultTCPTimeout)
	defer cancel()
	c, err := s.ssh.dialer.DialContext(dialer.WithPeerTimeout(dialCtx, sharedPeerTimeout), "tcp", s.ssh.addr)
	if err != nil {
		return nil, err
	}

	defer func() {
		safeConnClose(c, err)
	}()

	done := N.SetupContextForConn(ctx, c)
	defer done(&err)

	conn := &sshConn{Conn: c, watch: s.watch}
	clientConn, chans, reqs, err := ssh.NewClientConn(conn, s.ssh.addr, s.ssh.config)
	if err != nil {
		return nil, err
	}
	conn.ready()
	return ssh.NewClient(clientConn, chans, reqs), nil
}

func (s *sshClient) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.connecting != nil {
		s.connecting.err = net.ErrClosed
		s.connectedLocked()
	}
	if s.client != nil {
		return s.client.Close()
	}
	return nil
}

// sshConn is watched only after the handshake, which a server may take its time for: that
// it is silent then doesn't mean that the path died.
//
// It also forces the SSH transport to shut down when a write fails. handshakeTransport caches
// this error without closing the transport, which can leave the shared client permanently
// unusable while Wait remains blocked. Closing the connection lets the read and mux loops exit
// so the cached client can be discarded and replaced.
type sshConn struct {
	net.Conn
	watch   *pathWatch
	watched atomic.Pointer[watchedConn] // nil before the handshake is done
	closed  atomic.Bool
}

func (c *sshConn) ready() {
	c.watched.Store(c.watch.watchConn(c.Conn).(*watchedConn))
	if c.closed.Load() {
		_ = c.Close()
	}
}

func (c *sshConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.watched.Load() != nil {
		c.watch.progress.Add(1)
	}
	return n, err
}

func (c *sshConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err != nil {
		_ = c.Close()
	}
	return n, err
}

func (c *sshConn) Close() error {
	c.closed.Store(true)
	if watched := c.watched.Load(); watched != nil {
		return watched.Close()
	}
	return c.Conn.Close()
}

// ProxyInfo implements C.ProxyAdapter
func (s *Ssh) ProxyInfo() C.ProxyInfo {
	info := s.Base.ProxyInfo()
	info.DialerProxy = s.option.DialerProxy
	return info
}

// Close implements C.ProxyAdapter
func (s *Ssh) Close() error {
	return s.client.Close()
}

func NewSsh(option SshOption) (*Ssh, error) {
	addr := net.JoinHostPort(option.Server, strconv.Itoa(option.Port))

	config := ssh.ClientConfig{
		User:              option.UserName,
		HostKeyCallback:   ssh.InsecureIgnoreHostKey(),
		HostKeyAlgorithms: option.HostKeyAlgorithms,
	}

	if option.PrivateKey != "" {
		var b []byte
		var err error
		if strings.Contains(option.PrivateKey, "PRIVATE KEY") {
			b = []byte(option.PrivateKey)
		} else {
			path := C.Path.Resolve(option.PrivateKey)
			if !C.Path.IsSafePath(path) {
				return nil, C.Path.ErrNotSafePath(path)
			}
			b, err = os.ReadFile(path)
			if err != nil {
				return nil, err
			}
		}
		var pKey ssh.Signer
		if option.PrivateKeyPassphrase != "" {
			pKey, err = ssh.ParsePrivateKeyWithPassphrase(b, []byte(option.PrivateKeyPassphrase))
		} else {
			pKey, err = ssh.ParsePrivateKey(b)
		}
		if err != nil {
			return nil, err
		}

		config.Auth = append(config.Auth, ssh.PublicKeys(pKey))
	}

	if option.Password != "" {
		config.Auth = append(config.Auth, ssh.Password(option.Password))
	}

	if len(option.HostKey) != 0 {
		keys := make([]ssh.PublicKey, len(option.HostKey))
		for i, hostKey := range option.HostKey {
			key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(hostKey))
			if err != nil {
				return nil, fmt.Errorf("parse host key :%s", key)
			}
			keys[i] = key
		}
		config.HostKeyCallback = func(hostname string, remote net.Addr, key ssh.PublicKey) error {
			serverKey := key.Marshal()
			for _, hostKey := range keys {
				if bytes.Equal(serverKey, hostKey.Marshal()) {
					return nil
				}
			}
			return fmt.Errorf("host key mismatch, server send :%s %s", key.Type(), base64.StdEncoding.EncodeToString(serverKey))
		}
	}

	version := "SSH-2.0-OpenSSH_"
	if randv2.IntN(2) == 0 {
		version += "7." + strconv.Itoa(randv2.IntN(10))
	} else {
		version += "8." + strconv.Itoa(randv2.IntN(9))
	}
	config.ClientVersion = version

	outbound := &Ssh{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         addr,
			Type:         C.Ssh,
			ProviderName: option.ProviderName,
			UDP:          false,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option: &option,
		config: &config,
	}
	outbound.dialer = option.NewDialer(outbound.DialOptions())
	client, err := newSharedClient(func(watch *pathWatch) (*sshClient, error) {
		return &sshClient{ssh: outbound, watch: watch}, nil
	}, (*sshClient).Close)
	if err != nil {
		return nil, err
	}
	outbound.client = client
	return outbound, nil
}
