package realm

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/sing-quic/hysteria2/realm"
	"github.com/stretchr/testify/require"
)

// stunServer answers after delay, or never if that is negative.
func stunServer(t *testing.T, delay time.Duration) netip.AddrPort {
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })
	go func() {
		b := make([]byte, 1500)
		for {
			n, from, err := pc.ReadFromUDPAddrPort(b)
			if err != nil {
				return
			}
			if n != headerSize || delay < 0 {
				continue
			}
			answer := append([]byte(nil), b[:headerSize]...)
			binary.BigEndian.PutUint16(answer, 0x0101)
			binary.BigEndian.PutUint16(answer[2:], 12)
			answer = append(answer, 0, 0x20, 0, 8, 0, 1)
			answer = binary.BigEndian.AppendUint16(answer, from.Port()^(magicCookie>>16))
			ip := from.Addr().Unmap().As4()
			for i := range ip {
				ip[i] ^= b[4+i]
			}
			answer = append(answer, ip[:]...)
			time.AfterFunc(delay, func() { _, _ = pc.WriteToUDPAddrPort(answer, from) })
		}
	}()
	return pc.LocalAddr().(*net.UDPAddr).AddrPort()
}

func listen(t *testing.T) *net.UDPConn {
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })
	return pc
}

func discover(options *realm.Options, pc net.PacketConn) ([]netip.AddrPort, time.Duration, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	servers, err := realm.ResolveSTUNServers(ctx, options.STUNServers, options.Resolver, true, false)
	if err != nil {
		return nil, 0, err
	}
	addresses, err := realm.Discover(ctx, pc, servers)
	return addresses, time.Since(start), err
}

func lookupOf(hosts map[string]netip.Addr) realm.Resolver {
	return func(_ context.Context, host string, ipv4, _ bool) ([]netip.Addr, error) {
		if address, ok := hosts[host]; ok && ipv4 {
			return []netip.Addr{address}, nil
		}
		return nil, errors.New("no such host")
	}
}

func TestSTUNSomeServersGone(t *testing.T) {
	good := stunServer(t, 0)
	slower := stunServer(t, slowTimeout/3)
	dead := stunServer(t, -1)
	for _, test := range []struct {
		name    string
		servers []string
		limit   time.Duration
	}{
		{"all answer", []string{good.String(), slower.String()}, slowTimeout},
		{"one is dead", []string{dead.String(), good.String(), slower.String()}, 2 * slowTimeout},
		{"one has no address", []string{"gone.test", "good.test:" + good.String()[len("127.0.0.1:"):]}, slowTimeout},
		{"one has a bad port", []string{good.String(), "127.0.0.1:x"}, slowTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := &realm.Options{STUNServers: test.servers, Resolver: lookupOf(map[string]netip.Addr{"good.test": good.Addr()})}
			pc := listen(t)
			wrapped := NewSTUN(options).Wrap(pc)
			addresses, took, err := discover(options, wrapped)
			require.NoError(t, err)
			require.Equal(t, []netip.AddrPort{pc.LocalAddr().(*net.UDPAddr).AddrPort()}, addresses)
			require.Less(t, took, test.limit)
			require.Same(t, pc, Unwrap(wrapped))
		})
	}
}

func TestSTUNAllServersGone(t *testing.T) {
	options := &realm.Options{STUNServers: []string{"gone.test", "192.0.2.1:bad"}, Resolver: lookupOf(nil)}
	_, took, err := discover(options, NewSTUN(options).Wrap(listen(t)))
	require.Error(t, err)
	require.Less(t, took, slowTimeout)
}

// The sockets for IPv4 and IPv6 ask at the same time, and a dial waits for both.
func TestSTUNOneFamilyGone(t *testing.T) {
	good := stunServer(t, slowTimeout/5)
	dead := stunServer(t, -1)
	options := &realm.Options{STUNServers: []string{good.String(), dead.String()}, Resolver: lookupOf(nil)}
	stun := NewSTUN(options)
	placeholder := func(ip string) []netip.AddrPort {
		return []netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr(ip), placeholderPort)}
	}
	result := make(chan error, 1)
	start := time.Now()
	silent := stun.Wrap(listen(t))
	go func() {
		_, err := realm.Discover(context.Background(), silent, placeholder("192.0.2.2"))
		result <- err
	}()
	_, err := realm.Discover(context.Background(), stun.Wrap(listen(t)), placeholder("192.0.2.1"))
	require.NoError(t, err)
	require.Error(t, <-result)
	require.Less(t, time.Since(start), slowFamilyTimeout+time.Second)
}

// What was known stays in use while a name server is gone, and is renewed otherwise.
func TestSTUNAddressChange(t *testing.T) {
	old := netip.MustParseAddrPort("127.0.0.1:3478")
	var lookups atomic.Int32
	var fail atomic.Bool
	s := &server{host: "stun.test", port: old.Port()}
	lookup := func(ctx context.Context, _ string, _, _ bool) ([]netip.Addr, error) {
		if fail.Load() {
			return nil, errors.New("no name server")
		}
		if lookups.Add(1) == 1 {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.2")}, nil
	}
	address, err := s.address(lookup, false)
	require.NoError(t, err)
	require.Equal(t, old, address)
	fail.Store(true)
	address, err = s.address(lookup, false)
	require.NoError(t, err)
	require.Equal(t, old, address)
	time.Sleep(50 * time.Millisecond)
	fail.Store(false)
	require.Eventually(t, func() bool {
		address, err = s.address(lookup, false)
		require.NoError(t, err)
		return address.Addr() == netip.MustParseAddr("127.0.0.2")
	}, time.Second, 10*time.Millisecond)
}

// A deadline that the reader has set must survive the interruptions.
func TestSTUNKeepsDeadline(t *testing.T) {
	options := &realm.Options{STUNServers: []string{"gone.test"}, Resolver: lookupOf(nil)}
	pc := NewSTUN(options).Wrap(listen(t))
	require.NoError(t, pc.SetReadDeadline(time.Now().Add(300*time.Millisecond)))
	request := make([]byte, headerSize)
	request[1] = typeRequest
	binary.BigEndian.PutUint32(request[4:], magicCookie)
	time.AfterFunc(50*time.Millisecond, func() {
		_, _ = pc.WriteTo(request, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: placeholderPort})
	})
	b := make([]byte, 1500)
	start := time.Now()
	n, _, err := pc.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, headerSize, n)
	require.Less(t, time.Since(start), 200*time.Millisecond)
	_, _, err = pc.ReadFrom(b)
	var netErr net.Error
	require.True(t, errors.As(err, &netErr) && netErr.Timeout(), err)
	require.GreaterOrEqual(t, time.Since(start), 290*time.Millisecond)

	// other packets pass unchanged
	require.NoError(t, pc.SetReadDeadline(time.Time{}))
	peer := listen(t)
	_, err = pc.WriteTo(request, peer.LocalAddr())
	require.NoError(t, err)
	n, from, err := peer.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, request, b[:n])
	_, err = peer.WriteTo([]byte("x"), from)
	require.NoError(t, err)
	n, _, err = pc.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, "x", string(b[:n]))
}
