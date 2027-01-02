package outboundgroup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/require"
)

type member struct {
	C.Proxy
	name  string
	kind  C.AdapterType
	works atomic.Bool
	alive atomic.Bool
}

func (m *member) Name() string                      { return m.name }
func (m *member) Type() C.AdapterType               { return m.kind }
func (m *member) AliveForTestUrl(string) bool       { return m.alive.Load() }
func (m *member) LastDelayForTestUrl(string) uint16 { return 100 }

func (m *member) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	if !m.works.Load() {
		return nil, errors.New("i/o timeout")
	}
	return memberConn{}, nil
}

type memberConn struct{ C.Conn }

func (memberConn) AppendToChains(C.ProxyAdapter) {}
func (memberConn) Upstream() any                 { return nil }

type memberProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (p memberProvider) Name() string       { return "members" }
func (p memberProvider) Version() uint32    { return 1 }
func (p memberProvider) Proxies() []C.Proxy { return p.proxies }
func (p memberProvider) Touch()             {}
func (p memberProvider) HealthCheck()       {}

func (m *member) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	m.alive.Store(m.works.Load())
	return 0, nil
}

// The test URL may be what doesn't work, so without any member that passes the health check
// one that works must be found by the dials.
func TestGroupWithoutAliveMember(t *testing.T) {
	groups := map[string]func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error){
		"url-test": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewURLTest(option, URLTestOption{}, compatibleProxy{}, pd)
		},
		"fallback": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewFallback(option, FallbackOption{}, compatibleProxy{}, pd)
		},
	}
	for _, strategy := range []string{"consistent-hashing", "round-robin", "sticky-sessions"} {
		strategy := strategy
		groups[strategy] = func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewLoadBalance(option, LoadBalanceOption{Strategy: strategy}, compatibleProxy{}, pd)
		}
	}
	for name, newGroup := range groups {
		t.Run(name, func(t *testing.T) {
			members := map[string]*member{}
			var proxies []C.Proxy
			for _, name := range []string{"expires 2030-01-01", "a", "direct", "b", "c"} {
				m := &member{name: name, kind: C.Vless}
				if name == "direct" {
					m.kind = C.Direct
					m.works.Store(true)
				}
				members[name] = m
				proxies = append(proxies, m)
			}
			group, err := newGroup(GroupCommonOption{Name: name, URL: "http://test"}, []P.ProxyProvider{memberProvider{proxies: proxies}})
			require.NoError(t, err)
			use := func() string { return group.Unwrap(request("", "example.com"), true).Name() }
			dials := func() (failed int) { // until one works
				for ; failed < 100; failed++ {
					if conn, err := group.DialContext(context.Background(), request("", "example.com")); err == nil {
						require.NotNil(t, conn)
						return failed
					}
				}
				return failed
			}

			members["b"].works.Store(true)
			require.Equal(t, proxies[0].Name(), use())
			require.Equal(t, 2*lastResortMaxFailures, dials())
			require.Equal(t, "b", use())

			members["b"].works.Store(false)
			members["c"].works.Store(true)
			require.LessOrEqual(t, dials(), 6*lastResortMaxFailures)
			require.Equal(t, "c", use())

			// one that was in use because it passed
			members["a"].works.Store(true)
			members["a"].alive.Store(true)
			require.Zero(t, dials())
			members["a"].alive.Store(false)
			require.Equal(t, "a", use())
		})
	}
}

// Dials can also fail because of their destination.
func TestLastResortReturnsToWorkingMember(t *testing.T) {
	var proxies []C.Proxy
	for _, name := range []string{"x", "y", "good", "z"} {
		proxies = append(proxies, &member{name: name, kind: C.Vless})
	}
	var r lastResort
	now := time.Now()
	fail := func() {
		name := r.choose(proxies, now).Name()
		for i := 0; i < lastResortMaxFailures; i++ {
			r.dialFailed(name, errors.New("refused"), now)
		}
	}
	r.dialWorked("good")
	r.dialFailed("good", context.Canceled, now)
	var used []string
	for i := 0; i < 7; i++ {
		used = append(used, r.choose(proxies, now).Name())
		fail()
		now = now.Add(time.Second)
	}
	require.Equal(t, []string{"good", "x", "good", "y", "good", "z", "good"}, used)
	require.Equal(t, "x", r.choose(proxies, now).Name(), "failed longest ago")
	require.Equal(t, "y", r.choose(proxies[1:2], now).Name())
}

// The health check of a long list may take a while to get to the member in use.
func TestGroupTestsFailedMember(t *testing.T) {
	for name, newGroup := range map[string]func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error){
		"url-test": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewURLTest(option, URLTestOption{}, compatibleProxy{}, pd)
		},
		"fallback": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewFallback(option, FallbackOption{}, compatibleProxy{}, pd)
		},
	} {
		newGroup := newGroup
		t.Run(name, func(t *testing.T) {
			dead, good := &member{name: "dead", kind: C.Vless}, &member{name: "good", kind: C.Vless}
			dead.alive.Store(true)
			good.alive.Store(true)
			good.works.Store(true)
			group, err := newGroup(GroupCommonOption{Name: "group", URL: "http://test"}, []P.ProxyProvider{memberProvider{proxies: []C.Proxy{dead, good}}})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				_, err := group.DialContext(context.Background(), &C.Metadata{})
				return err == nil
			}, 3*time.Second, 10*time.Millisecond)
			require.False(t, dead.alive.Load())
		})
	}
}

// With little traffic there are hardly ever enough failures for a health check.
func TestGroupLeavesDeadMember(t *testing.T) {
	groups := map[string]func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error){
		"url-test": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewURLTest(option, URLTestOption{}, compatibleProxy{}, pd)
		},
		"fallback": func(option GroupCommonOption, pd []P.ProxyProvider) (C.ProxyAdapter, error) {
			return NewFallback(option, FallbackOption{}, compatibleProxy{}, pd)
		},
	}
	for name, newGroup := range groups {
		for _, dead := range []bool{true, false} { // or only the destination is
			a, b := &member{name: "a", kind: C.Vless}, &member{name: "b", kind: C.Vless}
			a.alive.Store(true)
			b.alive.Store(true)
			b.works.Store(true)
			var first C.Proxy = a
			if !dead {
				first = unreachable{a}
				a.works.Store(true)
			}
			group, err := newGroup(GroupCommonOption{Name: name, URL: "http://test"}, []P.ProxyProvider{memberProvider{proxies: []C.Proxy{first, b}}})
			require.NoError(t, err)
			use := func() string { return group.Unwrap(request("", "example.com"), true).Name() }
			require.Equal(t, "a", use())
			_, err = group.DialContext(context.Background(), request("", "example.com"))
			require.Error(t, err)
			if dead {
				require.Eventually(t, func() bool { return use() == "b" }, time.Second, time.Millisecond, name)
			} else {
				time.Sleep(50 * time.Millisecond)
				require.Equal(t, "a", use(), name)
			}
		}
	}
}

// unreachable passes every test, but gets no connection to the destination.
type unreachable struct{ *member }

func (unreachable) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, context.DeadlineExceeded
}
