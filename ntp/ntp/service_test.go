package ntp

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	mihomoNtp "github.com/metacubex/mihomo/ntp"

	"github.com/stretchr/testify/require"
)

type fixedResolver struct {
	resolver.Resolver
	ips []netip.Addr
}

func (r fixedResolver) Invalid() bool { return true } // which means the opposite

func (r fixedResolver) LookupIPv4(_ context.Context, host string) ([]netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip}, nil
	}
	if len(r.ips) == 0 {
		return nil, errors.New("certificate is not yet valid")
	}
	return r.ips, nil
}

func (r fixedResolver) LookupIP(ctx context.Context, host string) ([]netip.Addr, error) {
	return r.LookupIPv4(ctx, host)
}

// ntpServer answers with a clock that is ahead, and the given stratum.
func ntpServer(t *testing.T, ahead time.Duration, stratum *atomic.Int32) (port string) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })
	go func() {
		b := make([]byte, 512)
		for {
			n, addr, err := pc.ReadFrom(b)
			if err != nil {
				return
			}
			if n < 48 {
				continue
			}
			now := time.Now().Add(ahead)
			if stratum.Load() == 0 {
				now = now.Add(-365 * 24 * time.Hour)
			}
			seconds := uint64(now.Unix()+2208988800)<<32 | uint64(now.Nanosecond())<<32/1e9
			reply := make([]byte, 48)
			reply[0] = 4<<3 | 4
			reply[1] = byte(stratum.Load())
			copy(reply[24:32], b[40:48])
			for _, i := range []int{16, 32, 40} {
				binary.BigEndian.PutUint64(reply[i:], seconds)
			}
			_, _ = pc.WriteTo(reply, addr)
		}
	}()
	_, port, _ = net.SplitHostPort(pc.LocalAddr().String())
	return port
}

func offsetAbout(offset time.Duration) func() bool {
	return func() bool {
		d := mihomoNtp.GetOffset() - offset
		return -time.Second < d && d < time.Second
	}
}

// With a wrong clock no nameserver with TLS works, but the time server has to be found.
func TestWrongClock(t *testing.T) {
	old := resolver.ProxyServerHostResolver
	resolver.ProxyServerHostResolver = fixedResolver{}
	t.Cleanup(func() {
		ReCreateNTPService("", 0, "", nil, false, nil)
		resolver.ProxyServerHostResolver = old
	})
	var stratum atomic.Int32
	stratum.Store(2)
	port := ntpServer(t, 48*time.Hour, &stratum)
	ReCreateNTPService(net.JoinHostPort("ntp.test", port), 30, "", nil, false, fixedResolver{ips: []netip.Addr{netip.MustParseAddr("127.0.0.1")}})
	require.Eventually(t, offsetAbout(48*time.Hour), 3*time.Second, 10*time.Millisecond)
	require.WithinDuration(t, time.Now().Add(48*time.Hour), mihomoNtp.Now().Round(0), time.Minute)
}

// A server that refuses to answer more often does so with a packet without the time.
func TestRefused(t *testing.T) {
	t.Cleanup(func() { ReCreateNTPService("", 0, "", nil, false, nil) })
	var stratum atomic.Int32
	port := ntpServer(t, time.Hour, &stratum)
	ReCreateNTPService(net.JoinHostPort("127.0.0.1", port), 30, "", nil, false, nil)
	time.Sleep(200 * time.Millisecond)
	require.Zero(t, mihomoNtp.GetOffset())

	stratum.Store(16)
	globalMu.Lock()
	service := globalSrv
	globalMu.Unlock()
	require.ErrorIs(t, service.update(), errUnsynchronized) // asks again soon
	require.True(t, offsetAbout(time.Hour)())
	stratum.Store(3)
	require.NoError(t, service.update())
	require.True(t, offsetAbout(time.Hour)())
}
