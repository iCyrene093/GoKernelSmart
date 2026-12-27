package outbound

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// sharedTunnelMaxTimeouts is how many dials in a row may time out in a tunnel that
// another adapter takes over.
const sharedTunnelMaxTimeouts = 3

// tunnelAdapter is an adapter whose server knows it by a key or an address and serves
// it at a single place only.
type tunnelAdapter interface {
	ProxyAdapter
	// usable tells whether another adapter can go on with the tunnel.
	usable() bool
}

// rebinder is a tunnelAdapter that can replace its sockets without losing the tunnel.
// They may have been made with an interface, a routing mark, DNS servers or a proxy
// that aren't the configured ones anymore.
type rebinder interface{ rebind() }

// identified is a tunnelAdapter whose server mixes up two tunnels with the same identity,
// so connections of both fail as long as both are in use.
type identified interface{ identity() string }

// tunnelFollower is a tunnelAdapter that is used by others than its owner. They must
// use the tunnel that current returns instead.
type tunnelFollower interface {
	follow(current func() tunnelAdapter)
}

// After a reload the connections of before keep their tunnel, and one more with the
// same identity would take turns with it at being cut off, or cut it off for good. So
// an adapter takes over the tunnel of the one it replaces if the configuration is the
// same.
//
// If it isn't the same, the first use of the new adapter closes the tunnel of before when
// both have the same identity: its connections would be cut off anyway, and those of the
// new tunnel with them.
var sharedTunnels = tunnelRegistry{
	byConfig: make(map[string]*sharedTunnel),
	live:     make(map[*sharedTunnel]struct{}),
}

type tunnelRegistry struct {
	sync.Mutex
	byConfig map[string]*sharedTunnel
	live     map[*sharedTunnel]struct{}
}

// forget must be called with the lock held.
func (r *tunnelRegistry) forget(t *sharedTunnel) {
	delete(r.live, t)
	if r.byConfig[t.config] == t {
		delete(r.byConfig, t.config)
	}
}

type sharedTunnel struct {
	tunnelAdapter
	config      string
	iface       string
	routingMark int32
	timeouts    atomic.Int32 // of dials in a row
	replaced    atomic.Bool  // closed in favor of another one
	closeOnce   sync.Once
	closeErr    error
	refs        int // guarded by sharedTunnels
}

func (t *sharedTunnel) Close() error {
	t.closeOnce.Do(func() { t.closeErr = t.tunnelAdapter.Close() })
	return t.closeErr
}

// replaces tells whether t is for the same proxy as old, with a changed configuration.
func (t *sharedTunnel) replaces(old *sharedTunnel) bool {
	a, ok := t.tunnelAdapter.(identified)
	if !ok || t == old || t.Type() != old.Type() || t.Name() != old.Name() || t.ProxyInfo().ProviderName != old.ProxyInfo().ProviderName {
		return false
	}
	b, ok := old.tunnelAdapter.(identified)
	return ok && a.identity() == b.identity()
}

func (t *sharedTunnel) release() (err error) {
	sharedTunnels.Lock()
	t.refs--
	last := t.refs == 0
	if last {
		sharedTunnels.forget(t)
	}
	sharedTunnels.Unlock()
	if last {
		return t.Close()
	}
	return nil
}

func acquireSharedTunnel(config string) *sharedTunnel {
	sharedTunnels.Lock()
	defer sharedTunnels.Unlock()
	tunnel := sharedTunnels.byConfig[config]
	if tunnel != nil {
		tunnel.refs++
	}
	return tunnel
}

func newSharedTunnel(config string, adapter tunnelAdapter) *sharedTunnel {
	tunnel := &sharedTunnel{
		tunnelAdapter: adapter,
		config:        config,
		iface:         dialer.DefaultInterface.Load(),
		routingMark:   dialer.DefaultRoutingMark.Load(),
		refs:          1,
	}
	var replaced []*sharedTunnel
	sharedTunnels.Lock()
	for old := range sharedTunnels.live {
		if tunnel.replaces(old) {
			replaced = append(replaced, old)
			old.replaced.Store(true)
			sharedTunnels.forget(old)
		}
	}
	sharedTunnels.byConfig[config] = tunnel
	sharedTunnels.live[tunnel] = struct{}{}
	sharedTunnels.Unlock()
	for _, old := range replaced {
		log.Infoln("[%s](%s) close the tunnel of the former configuration", old.Type(), old.Name())
		_ = old.Close()
	}
	return tunnel
}

func (t *sharedTunnel) canTakeOver() bool {
	if t.replaced.Load() || t.timeouts.Load() >= sharedTunnelMaxTimeouts || !t.usable() {
		return false
	}
	if _, ok := t.tunnelAdapter.(rebinder); ok {
		return true
	}
	return t.ProxyInfo().DialerProxy == "" &&
		t.iface == dialer.DefaultInterface.Load() && t.routingMark == dialer.DefaultRoutingMark.Load()
}

// sharedTunnelAdapter uses the tunnel of its own adapter or of one it took over.
type sharedTunnelAdapter struct {
	ProxyAdapter // its own, has the options
	config       string

	mu     sync.Mutex
	held   *sharedTunnel // the one to take over
	tunnel *sharedTunnel // the one in use, from the first use on
	closed bool
}

// NewSharedTunnelAdapter returns an adapter that takes over the tunnel of a former one
// with the same config, for the types of proxies that need it. config must identify all
// options.
func NewSharedTunnelAdapter(adapter ProxyAdapter, config string) ProxyAdapter {
	own, ok := adapter.(tunnelAdapter)
	if !ok {
		return adapter
	}
	s := &sharedTunnelAdapter{ProxyAdapter: own, config: config, held: acquireSharedTunnel(config)}
	if follower, ok := own.(tunnelFollower); ok {
		follower.follow(func() tunnelAdapter { return s.current().tunnelAdapter })
	}
	return s
}

func (s *sharedTunnelAdapter) current() *sharedTunnel {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tunnel != nil {
		return s.tunnel
	}
	own := s.ProxyAdapter.(tunnelAdapter)
	if s.closed {
		return &sharedTunnel{tunnelAdapter: own}
	}

	held := s.held
	s.held = nil
	if held == nil {
		held = acquireSharedTunnel(s.config)
	}
	if held != nil {
		if held.canTakeOver() {
			log.Debugln("[%s](%s) keep the tunnel that is in use", s.Type(), s.Name())
			s.tunnel = held
			if r, ok := held.tunnelAdapter.(rebinder); ok {
				r.rebind()
			}
			return held
		}
		_ = held.release()
	}
	s.tunnel = newSharedTunnel(s.config, own)
	return s.tunnel
}

func (s *sharedTunnelAdapter) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	tunnel := s.current()
	conn, err := tunnel.DialContext(ctx, metadata)
	if err == nil {
		tunnel.timeouts.Store(0)
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		tunnel.timeouts.Add(1)
	}
	return conn, err
}

func (s *sharedTunnelAdapter) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	return s.current().ListenPacketContext(ctx, metadata)
}

func (s *sharedTunnelAdapter) ResolveUDP(ctx context.Context, metadata *C.Metadata) error {
	return s.current().ResolveUDP(ctx, metadata)
}

func (s *sharedTunnelAdapter) Close() (err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.held != nil {
		_ = s.held.release()
		s.held = nil
	}
	if s.tunnel != nil {
		err = s.tunnel.release()
		if s.tunnel.tunnelAdapter == s.ProxyAdapter {
			return err // others may still use it
		}
	}
	if ownErr := s.ProxyAdapter.Close(); err == nil {
		err = ownErr
	}
	return err
}
