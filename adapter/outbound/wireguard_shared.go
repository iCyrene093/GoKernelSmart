package outbound

import (
	"context"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// A WireGuard server knows a client by its key and has a single session with it. After
// a reload the connections of before keep their tunnel, and one more with the same key
// would take turns with it at being cut off. So a tunnel is handed over to the adapter
// that replaces its own with the same configuration, for as long as it is in use.
var wireGuardTunnels = struct {
	sync.Mutex
	byConfig map[string]*wireGuardTunnel
}{byConfig: make(map[string]*wireGuardTunnel)}

type wireGuardTunnel struct {
	*WireGuard
	refs int // guarded by wireGuardTunnels
}

type sharedWireGuard struct {
	*WireGuard // has the options, but isn't used for connections if another tunnel is
	config     string

	mu     sync.Mutex
	tunnel *wireGuardTunnel
	closed bool
}

// NewSharedWireGuard returns an adapter that takes over the tunnel of another one with
// the same config on its first use. config must identify all options.
func NewSharedWireGuard(w *WireGuard, config string) ProxyAdapter {
	return &sharedWireGuard{WireGuard: w, config: config}
}

func (s *sharedWireGuard) current() *WireGuard {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tunnel != nil {
		return s.tunnel.WireGuard
	}
	if s.closed {
		return s.WireGuard
	}

	wireGuardTunnels.Lock()
	tunnel := wireGuardTunnels.byConfig[s.config]
	takeOver := tunnel != nil && tunnel.hasSession()
	if !takeOver {
		tunnel = &wireGuardTunnel{WireGuard: s.WireGuard}
		wireGuardTunnels.byConfig[s.config] = tunnel
	}
	tunnel.refs++
	wireGuardTunnels.Unlock()

	s.tunnel = tunnel
	if takeOver {
		_ = s.WireGuard.Close()
		tunnel.rebind()
	}
	return tunnel.WireGuard
}

func (s *sharedWireGuard) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	return s.current().DialContext(ctx, metadata)
}

func (s *sharedWireGuard) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	return s.current().ListenPacketContext(ctx, metadata)
}

func (s *sharedWireGuard) ResolveUDP(ctx context.Context, metadata *C.Metadata) error {
	return s.current().ResolveUDP(ctx, metadata)
}

func (s *sharedWireGuard) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.tunnel == nil {
		return s.WireGuard.Close()
	}

	wireGuardTunnels.Lock()
	s.tunnel.refs--
	last := s.tunnel.refs == 0
	if last && wireGuardTunnels.byConfig[s.config] == s.tunnel {
		delete(wireGuardTunnels.byConfig, s.config)
	}
	wireGuardTunnels.Unlock()
	if last {
		return s.tunnel.Close()
	}
	return nil
}

// hasSession tells whether a server answered recently.
func (w *WireGuard) hasSession() bool {
	if !w.initOk.Load() || w.runCtx.Err() != nil {
		return false
	}
	state, err := w.device.IpcGet()
	return err == nil && wireGuardHasSession(state, time.Now())
}

// rebind replaces the socket, because the interface, the routing mark, the DNS servers
// or the proxy it was made with may not be the configured ones anymore. The session
// goes on, a server follows its client to another address.
func (w *WireGuard) rebind() {
	log.Debugln("[WG](%s) keep the tunnel that is in use", w.option.Name)
	if err := w.device.IpcSet("listen_port=0\n"); err != nil {
		log.Warnln("[WG](%s) failed to replace the socket: %s", w.option.Name, err)
	}
	if !w.canRecoverServerAddr() || !w.serverAddrMutex.TryLock() {
		return
	}
	go func() {
		defer w.serverAddrMutex.Unlock()
		ctx, cancel := context.WithTimeout(w.runCtx, wireGuardResolveTimeout)
		defer cancel()
		w.applyServerAddr(ctx)
	}()
}
