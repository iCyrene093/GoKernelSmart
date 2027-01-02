package outbound

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/masque"

	connectip "github.com/metacubex/connect-ip-go"
	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// udpRelay forwards datagrams to target and can cut the flows it has.
type udpRelay struct {
	pc     net.PacketConn
	target string

	mu    sync.Mutex
	flows map[string]*udpRelayFlow
}

type udpRelayFlow struct {
	net.Conn
	dead atomic.Bool
}

func newUDPRelay(t *testing.T, target string) *udpRelay {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &udpRelay{pc: pc, target: target, flows: map[string]*udpRelayFlow{}}
	t.Cleanup(func() {
		_ = pc.Close()
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, flow := range r.flows {
			_ = flow.Close()
		}
	})
	go func() {
		buf := make([]byte, 65535)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if flow := r.flow(addr); flow != nil && !flow.dead.Load() {
				_, _ = flow.Write(buf[:n])
			}
		}
	}()
	return r
}

func (r *udpRelay) flow(addr net.Addr) *udpRelayFlow {
	r.mu.Lock()
	defer r.mu.Unlock()
	if flow := r.flows[addr.String()]; flow != nil {
		return flow
	}
	conn, err := net.Dial("udp", r.target)
	if err != nil {
		return nil
	}
	flow := &udpRelayFlow{Conn: conn}
	r.flows[addr.String()] = flow
	go func() {
		buf := make([]byte, 65535)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			if !flow.dead.Load() {
				_, _ = r.pc.WriteTo(buf[:n], addr)
			}
		}
	}()
	return flow
}

func (r *udpRelay) cut() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, flow := range r.flows {
		flow.dead.Store(true)
	}
}

type masqueTestServer struct {
	addr   string
	pubKey string
	mute   atomic.Bool // don't answer requests
	mu     sync.Mutex
	conns  []*connectip.Conn
}

// newMasqueTestServer returns every UDP packet of the tunnel to its sender.
func newMasqueTestServer(t *testing.T) *masqueTestServer {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert, err := masque.GenerateCert(key)
	require.NoError(t, err)
	pub, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	require.NoError(t, err)

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &masqueTestServer{addr: pc.LocalAddr().String(), pubKey: base64.StdEncoding.EncodeToString(pub)}
	server := &http3.Server{
		EnableDatagrams: true,
		QUICConfig:      &quic.Config{EnableDatagrams: true},
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{
			Certificates: []tls.Certificate{{Certificate: cert, PrivateKey: key}},
		}),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.mute.Load() {
				<-r.Context().Done()
				return
			}
			if r.Proto != "cf-connect-ip" { // L4
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				_, _ = io.Copy(flushWriter{w}, r.Body)
				return
			}
			conn, err := (&connectip.Proxy{}).Proxy(w, nil)
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			all := netip.MustParsePrefix("0.0.0.0/0")
			_ = conn.AssignAddresses(ctx, []netip.Prefix{all})
			_ = conn.AdvertiseRoute(ctx, []connectip.IPRoute{{StartIP: netip.MustParseAddr("0.0.0.0"), EndIP: netip.MustParseAddr("255.255.255.255")}})
			s.mu.Lock()
			s.conns = append(s.conns, conn)
			s.mu.Unlock()
			for {
				packet, err := conn.ReadPacket()
				if err != nil {
					return
				}
				header := int(packet[0]&0xf) * 4
				if packet[0]>>4 != 4 || packet[9] != 17 || len(packet) < header+8 {
					continue
				}
				swap := func(a, b, n int) {
					for i := 0; i < n; i++ {
						packet[a+i], packet[b+i] = packet[b+i], packet[a+i]
					}
				}
				swap(12, 16, 4)
				swap(header, header+2, 2)
				_, _ = conn.WritePacket(packet)
			}
		}),
	}
	go func() { _ = server.Serve(pc) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = pc.Close()
	})
	return s
}

type flushWriter struct{ http.ResponseWriter }

func (w flushWriter) Write(b []byte) (int, error) {
	defer w.ResponseWriter.(http.Flusher).Flush()
	return w.ResponseWriter.Write(b)
}

func newTestMasque(t *testing.T, addr, pubKey, network string) *Masque {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	addrPort := netip.MustParseAddrPort(addr)
	m, err := NewMasque(MasqueOption{
		Name: "masque", Server: addrPort.Addr().String(), Port: int(addrPort.Port()),
		PrivateKey: base64.StdEncoding.EncodeToString(der), PublicKey: pubKey,
		Ip: "172.16.0.2", UDP: true, Network: network,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// echo opens a packet conn like a new session does and waits for an answer.
func echoThrough(proxy C.ProxyAdapter, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	dst := netip.MustParseAddrPort("10.1.2.3:4000")
	if !proxy.SupportUDP() {
		conn, err := proxy.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: dst.Addr(), DstPort: dst.Port()})
		if err != nil {
			return err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(timeout))
		if _, err = conn.Write([]byte("x")); err != nil {
			return err
		}
		_, err = conn.Read(make([]byte, 1))
		return err
	}
	pc, err := proxy.ListenPacketContext(ctx, &C.Metadata{NetWork: C.UDP, DstIP: dst.Addr(), DstPort: dst.Port()})
	if err != nil {
		return err
	}
	defer pc.Close()
	_ = pc.SetDeadline(time.Now().Add(timeout))
	if _, err = pc.WriteTo(make([]byte, 100), net.UDPAddrFromAddrPort(dst)); err != nil {
		return err
	}
	_, _, err = pc.ReadFrom(make([]byte, 2000))
	return err
}

func recoveryTime(proxy C.ProxyAdapter, limit time.Duration) time.Duration {
	start := time.Now()
	for time.Since(start) < limit {
		if echoThrough(proxy, time.Second) == nil {
			break
		}
	}
	return time.Since(start)
}

func TestMasqueRecovery(t *testing.T) {
	t.Run("path died", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		relay := newUDPRelay(t, server.addr)
		m := newTestMasque(t, relay.pc.LocalAddr().String(), server.pubKey, "")
		require.NoError(t, echoThrough(m, 5*time.Second))
		relay.cut()
		require.Less(t, recoveryTime(m, 50*time.Second), 15*time.Second)
	})
	t.Run("path died, no new connection", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		relay := newUDPRelay(t, server.addr)
		m := newTestMasque(t, relay.pc.LocalAddr().String(), server.pubKey, "")
		dst := netip.MustParseAddrPort("10.1.2.3:4000")
		pc, err := m.ListenPacketContext(context.Background(), &C.Metadata{NetWork: C.UDP, DstIP: dst.Addr(), DstPort: dst.Port()})
		require.NoError(t, err)
		defer pc.Close()
		echo := func() bool {
			_ = pc.SetDeadline(time.Now().Add(500 * time.Millisecond))
			_, _ = pc.WriteTo(make([]byte, 100), net.UDPAddrFromAddrPort(dst))
			_, _, err := pc.ReadFrom(make([]byte, 2000))
			return err == nil
		}
		for i := 0; i < 2; i++ {
			require.Eventually(t, echo, 15*time.Second, time.Millisecond)
			relay.cut()
			require.False(t, echo())
		}
		require.Eventually(t, echo, 15*time.Second, time.Millisecond)
	})
	t.Run("path died, L4", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		relay := newUDPRelay(t, server.addr)
		m := newTestMasque(t, relay.pc.LocalAddr().String(), server.pubKey, "h3-l4proxy")
		require.NoError(t, echoThrough(m, 5*time.Second))
		relay.cut()
		require.Less(t, recoveryTime(m, 50*time.Second), 15*time.Second)
	})
	t.Run("silent server", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		server.mute.Store(true)
		m := newTestMasque(t, server.addr, server.pubKey, "")
		require.Error(t, echoThrough(m, time.Second))
		server.mute.Store(false)
		require.Less(t, recoveryTime(m, 40*time.Second), 15*time.Second)
	})
	t.Run("first request gives up", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		m := newTestMasque(t, server.addr, server.pubKey, "")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		m.dialer = dialingDialer{Dialer: m.dialer, dialing: func() {
			cancel()
			time.Sleep(50 * time.Millisecond) // or it may be connected before this is noticed
		}}
		require.Error(t, m.run(ctx))
		require.Eventually(t, m.running.Load, 5*time.Second, time.Millisecond)
	})
	t.Run("closed by server", func(t *testing.T) {
		t.Parallel()
		server := newMasqueTestServer(t)
		m := newTestMasque(t, server.addr, server.pubKey, "")
		require.NoError(t, echoThrough(m, 5*time.Second))
		server.mu.Lock()
		_ = server.conns[0].Close()
		server.mu.Unlock()
		require.Less(t, recoveryTime(m, 20*time.Second), 3*time.Second)
	})
}

type dialingDialer struct {
	C.Dialer
	dialing func()
}

func (d dialingDialer) ListenPacket(ctx context.Context, network, address string, rAddrPort netip.AddrPort) (net.PacketConn, error) {
	d.dialing()
	return d.Dialer.ListenPacket(ctx, network, address, rAddrPort)
}

// A reload makes a second adapter. Sessions of the first one must go on, on one tunnel.
func TestMasqueReload(t *testing.T) {
	for _, network := range []string{"", "h3-l4proxy"} {
		t.Run("network "+network, func(t *testing.T) {
			server := newMasqueTestServer(t)
			m := newTestMasque(t, server.addr, server.pubKey, network)
			adapter := func() C.ProxyAdapter {
				next, err := NewMasque(m.option)
				require.NoError(t, err)
				return NewSharedTunnelAdapter(next, t.Name())
			}
			dst := netip.MustParseAddrPort("10.1.2.3:4000")
			current := adapter()
			open := func() func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if network != "" {
					conn, err := current.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: dst.Addr(), DstPort: dst.Port()})
					require.NoError(t, err)
					t.Cleanup(func() { _ = conn.Close() })
					return func() {
						_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
						_, err := conn.Write([]byte("x"))
						require.NoError(t, err)
						_, err = conn.Read(make([]byte, 1))
						require.NoError(t, err)
					}
				}
				pc, err := current.ListenPacketContext(ctx, &C.Metadata{NetWork: C.UDP, DstIP: dst.Addr(), DstPort: dst.Port()})
				require.NoError(t, err)
				t.Cleanup(func() { _ = pc.Close() })
				return func() {
					_ = pc.SetDeadline(time.Now().Add(3 * time.Second))
					_, err := pc.WriteTo(make([]byte, 100), net.UDPAddrFromAddrPort(dst))
					require.NoError(t, err)
					_, _, err = pc.ReadFrom(make([]byte, 2000))
					require.NoError(t, err)
				}
			}
			var sessions []func()
			for i := 0; i < 4; i++ {
				sessions = append(sessions, open())
				for _, echo := range sessions {
					echo()
				}
				next := adapter()
				former := current
				current = next
				sessions = append(sessions, open())
				require.NoError(t, former.Close())
				for _, echo := range sessions {
					echo()
				}
			}
			server.mu.Lock()
			if network == "" {
				require.Len(t, server.conns, 1)
			}
			server.mu.Unlock()
			require.NoError(t, current.Close())
		})
	}
}
