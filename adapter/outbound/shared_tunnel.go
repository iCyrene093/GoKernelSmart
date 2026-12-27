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

// tunnelFollower is a tunnelAdapter that is used by others than its owner. They must
// use the tunnel that current returns instead.
type tunnelFollower interface {
	follow(current func() tunnelAdapter)
}

// After a reload the connections of before keep their tunnel, and one more with the
// same identity would take turns with it at being cut off, or cut it off for good. So
// an adapter takes over the tunnel of the one it replaces if the configuration is the
// same.
var sharedTunnels = struct {
	sync.Mutex
	byConfig map[string]*sharedTunnel
}{byConfig: make(map[string]*sharedTunnel)}

type sharedTunnel struct {
	tunnelAdapter
	config      string
	iface       string
	routingMark int32
	timeouts    atomic.Int32 // of dials in a row
	refs        int          // guarded by sharedTunnels
}

func (t *sharedTunnel) release() (err error) {
	sharedTunnels.Lock()
	t.refs--
	last := t.refs == 0
	if last && sharedTunnels.byConfig[t.config] == t {
		delete(sharedTunnels.byConfig, t.config)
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
	sharedTunnels.Lock()
	sharedTunnels.byConfig[config] = tunnel
	sharedTunnels.Unlock()
	return tunnel
}

func (t *sharedTunnel) canTakeOver() bool {
	if t.timeouts.Load() >= sharedTunnelMaxTimeouts || !t.usable() {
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
