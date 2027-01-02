package provider

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type testedProxy struct {
	C.Proxy
	name  string
	wait  time.Duration
	tests atomic.Int32
}

func (p *testedProxy) Name() string                          { return p.name }
func (p *testedProxy) AliveForTestUrl(string) bool           { return true }
func (p *testedProxy) LastDelayForTestUrl(url string) uint16 { return 0 }

func (p *testedProxy) URLTest(ctx context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.tests.Add(1)
	select {
	case <-time.After(p.wait):
		return 1, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func testedProxies(n int, wait time.Duration) (proxies []C.Proxy, tests func() (sum int)) {
	for i := 0; i < n; i++ {
		proxies = append(proxies, &testedProxy{name: fmt.Sprint(i), wait: wait})
	}
	return proxies, func() (sum int) {
		for _, p := range proxies {
			sum += int(p.(*testedProxy).tests.Load())
		}
		return
	}
}

// The proxies of an updated subscription have to be tested at once, not only after the
// next interval.
func TestHealthCheckOfNewProxies(t *testing.T) {
	old, oldTests := testedProxies(200, 200*time.Millisecond)
	hc := NewHealthCheck(old, "http://a.test", 1000, 300, false, nil)
	hc.registerHealthCheckTask("http://b.test", nil, "", 300)
	defer hc.close()
	bp := &baseProvider{healthCheck: hc}
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		hc.check()
	}()
	require.Eventually(t, func() bool { return oldTests() > 0 }, time.Second, time.Millisecond)

	// while a check of the old ones is running, which then has no use any more
	second, secondTests := testedProxies(5, time.Millisecond)
	bp.setProxies(second)
	require.Eventually(t, func() bool { return secondTests() == 10 }, time.Second, time.Millisecond)
	select {
	case <-checked:
	case <-time.After(2 * time.Second):
		t.Fatal("still testing proxies that are gone")
	}
	require.Less(t, oldTests(), 50)

	// right after a check
	hc.check()
	third, thirdTests := testedProxies(5, time.Millisecond)
	bp.setProxies(third)
	require.Eventually(t, func() bool { return thirdTests() == 10 }, time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 10, secondTests())
	require.Equal(t, 10, thirdTests())
}

// A group must not use a proxy that is known to be dead just because the subscription
// was updated or the config loaded again.
func TestResultsOfReplacedProxies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	closed := httptest.NewServer(nil)
	closed.Close()
	newProxy := func(name, addr string) C.Proxy {
		return adapter.NewProxy(&dialedAdapter{Base: outbound.NewBase(outbound.BaseOption{Name: name, Addr: addr, Type: C.Shadowsocks})})
	}
	newProvider := func() *baseProvider {
		return &baseProvider{healthCheck: NewHealthCheck(nil, server.URL, 1000, 300, false, nil)}
	}
	dead, good := closed.Listener.Addr().String(), server.Listener.Addr().String()

	old := newProvider()
	old.setProxies([]C.Proxy{newProxy("dead", dead), newProxy("moved", dead), newProxy("good", good)})
	old.healthCheck.check()
	require.False(t, old.proxies[0].AliveForTestUrl(server.URL))

	replaces := newProvider()
	replaces.Replace(old.Proxies())
	for name, bp := range map[string]*baseProvider{"update": old, "reload": replaces} {
		bp.healthCheck.url = "" // no test of the new ones
		proxies := []C.Proxy{newProxy("dead", dead), newProxy("moved", good), newProxy("good", good), newProxy("renamed", dead), newProxy("new", good)}
		bp.setProxies(proxies)
		require.False(t, proxies[0].AliveForTestUrl(server.URL), name)
		require.Len(t, proxies[0].DelayHistoryForTestUrl(server.URL), 1, name)
		require.True(t, proxies[1].AliveForTestUrl(server.URL), name)
		require.Less(t, proxies[2].LastDelayForTestUrl(server.URL), uint16(1000), name)
		require.False(t, proxies[3].AliveForTestUrl(server.URL), name)
		require.Empty(t, proxies[4].DelayHistory(), name)
	}
}

type dialedAdapter struct{ *outbound.Base }

func (d *dialedAdapter) DialContext(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, "tcp", d.Addr())
	if err != nil {
		return nil, err
	}
	return outbound.NewConn(c, d), nil
}
