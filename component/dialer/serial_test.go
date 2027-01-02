package dialer

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"

	"github.com/stretchr/testify/assert"
)

// fakeNet has servers that answer after a time, and others that never do.
type fakeNet struct {
	mu      sync.Mutex
	answers map[string]time.Duration // less than 0 refuses the connection
	dials   []string
	open    int
	active  int
	most    int
}

type fakeConn struct {
	net.Conn
	host string
	net  *fakeNet
}

func (c *fakeConn) Close() error {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	c.net.open--
	return nil
}

func (f *fakeNet) DialContext(ctx context.Context, _, address string) (net.Conn, error) {
	host, _, _ := net.SplitHostPort(address)
	f.mu.Lock()
	f.dials = append(f.dials, host)
	f.active++
	f.most = max(f.most, f.active)
	delay, answers := f.answers[host]
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.active--
		f.mu.Unlock()
	}()
	if delay < 0 {
		return nil, errors.New("refused")
	}
	var answer <-chan time.Time
	if answers {
		answer = time.After(delay)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-answer:
		f.mu.Lock()
		f.open++
		f.mu.Unlock()
		return &fakeConn{host: host, net: f}, nil
	}
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func addrs(t *testing.T, ips ...string) (list []netip.Addr) {
	resolver.ResetUnreachable()
	t.Cleanup(resolver.ResetUnreachable)
	for _, ip := range ips {
		list = append(list, netip.MustParseAddr(ip))
	}
	return
}

func TestSerialDialSilentAddress(t *testing.T) {
	ips := addrs(t, "192.0.2.1", "192.0.2.2")
	f := &fakeNet{answers: map[string]time.Duration{"192.0.2.2": 20 * time.Millisecond}}
	opt := option{netDialer: f}

	// without a deadline, as with the transports of net/http
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	conn, err := serialDialContext(ctx, "tcp", ips, "443", opt)
	assert.NoError(t, err)
	assert.Equal(t, "192.0.2.2", conn.(*fakeConn).host)
	assert.Less(t, time.Since(start), 2*serialDialDelay)

	// the next connection goes to the address that works
	start = time.Now()
	conn, err = serialDialContext(ctx, "tcp", ips, "443", opt)
	assert.NoError(t, err)
	assert.Equal(t, "192.0.2.2", conn.(*fakeConn).host)
	assert.Less(t, time.Since(start), serialDialDelay)
	assert.Equal(t, []string{"192.0.2.1", "192.0.2.2", "192.0.2.2"}, f.dials)
	assert.Equal(t, ips, addrsOf("192.0.2.1", "192.0.2.2"), "the list belongs to the resolver")
}

func addrsOf(ips ...string) (list []netip.Addr) {
	for _, ip := range ips {
		list = append(list, netip.MustParseAddr(ip))
	}
	return
}

func TestSerialDialRefused(t *testing.T) {
	ips := addrs(t, "192.0.2.1", "192.0.2.2")
	f := &fakeNet{answers: map[string]time.Duration{"192.0.2.1": -1, "192.0.2.2": 0}}
	start := time.Now()
	_, err := serialDialContext(context.Background(), "tcp", ips, "443", option{netDialer: f})
	assert.NoError(t, err)
	assert.Less(t, time.Since(start), serialDialDelay)

	resolver.ResetUnreachable()
	f.answers["192.0.2.2"] = -1
	_, err = serialDialContext(context.Background(), "tcp", ips, "443", option{netDialer: f})
	assert.ErrorContains(t, err, "refused")
}

func TestSerialDialSlowAddress(t *testing.T) {
	// The first address is only slow. It is used, and the other connection is closed.
	ips := addrs(t, "192.0.2.1", "192.0.2.2")
	f := &fakeNet{answers: map[string]time.Duration{
		"192.0.2.1": serialDialDelay + 50*time.Millisecond,
		"192.0.2.2": 100 * time.Millisecond,
	}}
	conn, err := serialDialContext(context.Background(), "tcp", ips, "443", option{netDialer: f})
	assert.NoError(t, err)
	assert.Equal(t, "192.0.2.1", conn.(*fakeConn).host)
	time.Sleep(200 * time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, 1, f.open)
	assert.Equal(t, ips, resolver.PreferReachable(ips), "the second address had less time")
}

func TestSerialDialManyAddresses(t *testing.T) {
	ips := addrs(t, "192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4", "192.0.2.5")
	f := &fakeNet{answers: map[string]time.Duration{"192.0.2.5": 0}}
	start := time.Now()
	conn, err := serialDialContext(context.Background(), "tcp", ips, "443", option{netDialer: f})
	assert.NoError(t, err)
	assert.Equal(t, "192.0.2.5", conn.(*fakeConn).host)
	assert.InDelta(t, 4*serialDialDelay, time.Since(start), float64(serialDialDelay)/2)
	assert.LessOrEqual(t, f.most, serialDialLimit+1) // one may not have ended yet

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	delete(f.answers, "192.0.2.5")
	_, err = serialDialContext(ctx, "tcp", ips, "443", option{netDialer: f})
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestUnconfirmedDial(t *testing.T) {
	assert.True(t, option{netDialer: &fakeNet{}}.confirmsPeer("udp"), "QUIC")
	assert.True(t, option{}.confirmsPeer("tcp"))
	assert.False(t, option{}.confirmsPeer("udp4"))
	assert.False(t, option{tfo: true}.confirmsPeer("tcp"))

	ips := addrs(t, "127.0.0.2", "127.0.0.3")
	dial := func() string {
		conn, err := unconfirmedDialContext(context.Background(), "udp", ips, "9", option{})
		if !assert.NoError(t, err) {
			return ""
		}
		defer conn.Close()
		return conn.RemoteAddr().String()
	}
	assert.Equal(t, "127.0.0.2:9", dial())
	resolver.NoteAnswer(ips[0], false)
	assert.Equal(t, "127.0.0.3:9", dial())
	resolver.NoteAnswer(ips[1], false)
	assert.Equal(t, "127.0.0.2:9", dial())
}
