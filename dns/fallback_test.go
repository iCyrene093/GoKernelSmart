package dns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type slowClient struct {
	canceled atomic.Int32
	delay    time.Duration
	ip       string // none for NXDOMAIN unless noData is set
	noData   bool
	nxDomain bool // with a SOA record
	noSOA    bool
	rcode    int
	err      error
}

func (c *slowClient) Address() string  { return "slow" }
func (c *slowClient) ResetConnection() {}
func (c *slowClient) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	select {
	case <-time.After(c.delay):
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.Canceled) {
			c.canceled.Add(1)
		}
		return nil, ctx.Err()
	}
	if c.err != nil {
		return nil, c.err
	}
	r := new(D.Msg)
	r.SetReply(m)
	if c.rcode != 0 {
		r.Rcode = c.rcode
		return r, nil
	}
	if c.noData || c.nxDomain {
		if c.nxDomain {
			r.Rcode = D.RcodeNameError
		}
		if !c.noSOA {
			r.Ns = []D.RR{&D.SOA{Hdr: D.RR_Header{Name: "example.", Rrtype: D.TypeSOA, Class: D.ClassINET, Ttl: 600}, Minttl: 600}}
		}
	} else if c.ip == "" {
		r.Rcode = D.RcodeNameError
	} else {
		r.Answer = []D.RR{&D.A{Hdr: D.RR_Header{Name: m.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 60}, A: net.ParseIP(c.ip)}}
	}
	return r, nil
}

type pollutedIP struct{ C.IpMatcher }

func (pollutedIP) MatchIp(ip netip.Addr) bool { return ip.String() == "192.0.2.66" }

func TestFallbackWhenMainIsSilent(t *testing.T) {
	const never = time.Hour
	fail := errors.New("fail")
	for name, tt := range map[string]struct {
		main, fallback *slowClient
		ip             string // none for an error or NXDOMAIN
		min, max       time.Duration
	}{
		"main answers":            {&slowClient{ip: "192.0.2.1"}, &slowClient{ip: "192.0.2.2"}, "192.0.2.1", 0, time.Second},
		"main is slow":            {&slowClient{ip: "192.0.2.1", delay: time.Second}, &slowClient{ip: "192.0.2.2"}, "192.0.2.1", time.Second, 2 * time.Second},
		"main is polluted":        {&slowClient{ip: "192.0.2.66"}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2", 0, time.Second},
		"main fails":              {&slowClient{err: fail}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2", 0, time.Second},
		"main is silent":          {&slowClient{delay: never}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2", mainPatience, 3 * time.Second},
		"both are slow":           {&slowClient{delay: never}, &slowClient{ip: "192.0.2.2", delay: 3 * time.Second / 2}, "192.0.2.2", mainPatience, 4 * time.Second},
		"only main knows it":      {&slowClient{ip: "192.0.2.1", delay: 5 * time.Second / 2}, &slowClient{}, "192.0.2.1", 0, 3 * time.Second},
		"main late, fallback off": {&slowClient{ip: "192.0.2.1", delay: 5 * time.Second / 2}, &slowClient{err: fail}, "192.0.2.1", 0, 3 * time.Second},
		"both are silent":         {&slowClient{delay: never}, &slowClient{delay: never}, "", 4 * time.Second, 6 * time.Second},
	} {
		tt := tt
		for _, lazy := range []bool{false, true} {
			lazy := lazy
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := &Resolver{main: []dnsClient{tt.main}, fallback: []dnsClient{tt.fallback}, fallbackLazyQuery: lazy, fallbackIPFilters: []C.IpMatcher{pollutedIP{}}}
				query := new(D.Msg)
				query.SetQuestion("example.com.", D.TypeA)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				start := time.Now()
				msg, _, err := r.ipExchange(ctx, query)
				took := time.Since(start)
				require.GreaterOrEqual(t, took, tt.min)
				require.Less(t, took, tt.max)
				if tt.ip == "" {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tt.ip, msgToIP(msg)[0].String())
			})
		}
	}
}

// A negative fallback can otherwise hide the main address for the entire SOA TTL.
func TestFallbackNoDataWaitsForMain(t *testing.T) {
	for name, lazy := range map[string]bool{"lazy": true, "parallel": false} {
		lazy := lazy
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			main := &slowClient{delay: mainPatience + 500*time.Millisecond, ip: "192.0.2.1"}
			r := &Resolver{
				main:              []dnsClient{main},
				fallback:          []dnsClient{&slowClient{noData: true}},
				fallbackLazyQuery: lazy,
				cache:             Config{}.newCache(),
			}
			ips, err := r.LookupIPv4(context.Background(), "host.example")
			require.NoError(t, err)
			require.Equal(t, []netip.Addr{netip.MustParseAddr(main.ip)}, ips)
			q := D.Question{Name: "host.example.", Qtype: D.TypeA, Qclass: D.ClassINET}
			cached, _, hit := getMsgFromCache(r.cache, q)
			require.True(t, hit)
			require.Equal(t, ips, msgToIP(cached))
		})
	}
}

// Most names have no IPv6 address. With silent main servers their lookup must not take the
// whole time that an application waits, and the answer must not hide the main one for long.
func TestFallbackNoDataWhenMainIsSilent(t *testing.T) {
	for name, lazy := range map[string]bool{"lazy": true, "parallel": false} {
		lazy := lazy
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := &Resolver{
				main:              []dnsClient{&slowClient{delay: time.Hour}},
				fallback:          []dnsClient{&slowClient{noData: true}},
				fallbackLazyQuery: lazy,
				cache:             Config{}.newCache(),
			}
			query := new(D.Msg)
			query.SetQuestion("host.example.", D.TypeAAAA)
			start := time.Now()
			msg, err := r.ExchangeContext(context.Background(), query)
			require.NoError(t, err)
			require.Less(t, time.Since(start), 4*time.Second)
			require.Equal(t, D.RcodeSuccess, msg.Rcode)
			require.Empty(t, msg.Answer)
			_, expires, hit := getMsgFromCache(r.cache, query.Question[0])
			require.True(t, hit)
			require.LessOrEqual(t, time.Until(expires), noDataTTL*time.Second)
		})
	}
}

// The answer without a record that is given meanwhile must neither stop the main servers nor
// be kept for long, or a name that takes them longer never resolves.
func TestFallbackNoDataIsReplacedByLateMain(t *testing.T) {
	for name, tt := range map[string]struct {
		main     *slowClient
		fallback *slowClient
		reset    bool
		ip       string        // cached in the end, none for no record
		ttl      time.Duration // at most
	}{
		"main is late":             {&slowClient{delay: 3500 * time.Millisecond, ip: "192.0.2.1"}, &slowClient{noData: true}, false, "192.0.2.1", time.Minute},
		"both are late":            {&slowClient{delay: 4200 * time.Millisecond, ip: "192.0.2.1"}, &slowClient{noData: true, delay: 3500 * time.Millisecond}, false, "192.0.2.1", time.Minute},
		"main confirms late":       {&slowClient{delay: 3500 * time.Millisecond, noData: true}, &slowClient{noData: true}, false, "", 10 * time.Minute},
		"main is polluted late":    {&slowClient{delay: 3500 * time.Millisecond, ip: "192.0.2.66"}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"network changed":          {&slowClient{delay: 3500 * time.Millisecond, ip: "192.0.2.1"}, &slowClient{noData: true}, true, "", noDataTTL * time.Second},
		"main fails at once":       {&slowClient{err: errors.New("fail")}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"main fails after a time":  {&slowClient{err: errors.New("fail"), delay: 2500 * time.Millisecond}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"fails, fallback is slow":  {&slowClient{err: errors.New("fail"), delay: 2500 * time.Millisecond}, &slowClient{noData: true, delay: 2800 * time.Millisecond}, false, "", noDataTTL * time.Second},
		"main is polluted":         {&slowClient{ip: "192.0.2.66"}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"polluted after a time":    {&slowClient{ip: "192.0.2.66", delay: 2500 * time.Millisecond}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"main can't parse it":      {&slowClient{rcode: D.RcodeFormatError}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"main doesn't support it":  {&slowClient{rcode: D.RcodeNotImplemented}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"unsupported after a time": {&slowClient{rcode: D.RcodeNotImplemented, delay: 2500 * time.Millisecond}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"unsupported late":         {&slowClient{rcode: D.RcodeNotImplemented, delay: 3500 * time.Millisecond}, &slowClient{noData: true}, false, "", noDataTTL * time.Second},
		"main knows no such name":  {&slowClient{nxDomain: true}, &slowClient{noData: true}, false, "", 10 * time.Minute},
		"fails, unknown name":      {&slowClient{err: errors.New("fail")}, &slowClient{nxDomain: true}, false, "", noDataTTL * time.Second},
	} {
		tt := tt
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := &Resolver{main: []dnsClient{tt.main}, fallback: []dnsClient{tt.fallback}, fallbackIPFilters: []C.IpMatcher{pollutedIP{}}, cache: Config{}.newCache()}
			query := new(D.Msg)
			query.SetQuestion("host.example.", D.TypeA)
			start := time.Now()
			msg, err := r.ExchangeContext(context.Background(), query)
			require.NoError(t, err)
			require.Less(t, time.Since(start), 4*time.Second)
			require.Empty(t, msg.Answer)
			for _, rr := range msg.Ns {
				if !tt.main.nxDomain { // that confirms it at once
					require.LessOrEqual(t, rr.Header().Ttl, uint32(noDataTTL))
				}
			}
			if tt.reset {
				r.ResetConnection()
			}
			time.Sleep(time.Until(start.Add(4500 * time.Millisecond)))
			cached, expires, hit := getMsgFromCache(r.cache, query.Question[0])
			require.True(t, hit)
			require.LessOrEqual(t, time.Until(expires), tt.ttl)
			if tt.ip == "" {
				require.Empty(t, cached.Answer)
			} else {
				require.Equal(t, []netip.Addr{netip.MustParseAddr(tt.ip)}, msgToIP(cached))
			}
			if name := t.Name(); tt.ttl > time.Minute {
				require.Greater(t, time.Until(expires), time.Minute, name)
			}
			require.Zero(t, tt.main.canceled.Load(), "main servers were given up")
		})
	}
}

func TestFallbackNoDataKeepsExpiredAnswer(t *testing.T) {
	for name, delay := range map[string]time.Duration{"main is late": 3500 * time.Millisecond, "main is silent": time.Hour} {
		delay := delay
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := &Resolver{main: []dnsClient{&slowClient{delay: delay, ip: "192.0.2.1"}}, fallback: []dnsClient{&slowClient{noData: true}}, cache: Config{}.newCache()}
			query := new(D.Msg)
			query.SetQuestion("host.example.", D.TypeA)
			old, _ := (&slowClient{ip: "192.0.2.9"}).ExchangeContext(context.Background(), query)
			r.cache.SetWithExpire(query.Question[0].String(), old, time.Now().Add(-time.Second))
			start := time.Now()
			at := func(after time.Duration) string {
				time.Sleep(time.Until(start.Add(after)))
				msg, _, hit := getMsgFromCache(r.cache, query.Question[0])
				require.True(t, hit)
				if ips := msgToIP(msg); len(ips) > 0 {
					return ips[0].String()
				}
				return ""
			}
			msg, err := r.ExchangeContext(context.Background(), query)
			require.NoError(t, err)
			require.Equal(t, "192.0.2.9", msgToIP(msg)[0].String())
			require.Equal(t, "192.0.2.9", at(3250*time.Millisecond))
			if delay < time.Minute {
				require.Equal(t, "192.0.2.1", at(4*time.Second))
			} else {
				require.Equal(t, "", at(5500*time.Millisecond))
			}
		})
	}
}

// scriptedClient answers each query in another way.
type scriptedClient struct {
	calls   atomic.Int32
	answers []*slowClient
}

func (c *scriptedClient) Address() string  { return "scripted" }
func (c *scriptedClient) ResetConnection() {}
func (c *scriptedClient) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	n := int(c.calls.Add(1)) - 1
	if n >= len(c.answers) {
		return nil, errors.New("unexpected query")
	}
	return c.answers[n].ExchangeContext(ctx, m)
}

// The main servers may answer a lookup only after a later one for the same name is done.
func TestFallbackLateMainKeepsNewerAnswer(t *testing.T) {
	const late = 4 * time.Second
	for name, tt := range map[string]struct {
		first, second *slowClient
		ip            string // cached in the end
	}{
		"late without a record":   {&slowClient{delay: late, noData: true}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2"},
		"late with an old record": {&slowClient{delay: late, ip: "192.0.2.1"}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2"},
		"late failure":            {&slowClient{delay: late, err: errors.New("fail")}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2"},
		"never":                   {&slowClient{delay: time.Hour}, &slowClient{ip: "192.0.2.2"}, "192.0.2.2"},
		// the later lookup knows nothing for sure and must not hide the address that arrived meanwhile
		"later one fails after": {&slowClient{delay: 3500 * time.Millisecond, ip: "192.0.2.1"}, &slowClient{delay: 700 * time.Millisecond, err: errors.New("fail")}, "192.0.2.1"},
	} {
		tt := tt
		for _, lazy := range []bool{false, true} {
			lazy := lazy
			for _, expired := range []bool{false, true} { // or the name wasn't cached before
				expired := expired
				t.Run(fmt.Sprintf("%s/lazy=%t/expired=%t", name, lazy, expired), func(t *testing.T) {
					t.Parallel()
					fallback := &slowClient{noData: true, noSOA: !expired} // not cached, so the name is looked up again
					r := &Resolver{main: []dnsClient{&scriptedClient{answers: []*slowClient{tt.first, tt.second}}}, fallback: []dnsClient{fallback}, fallbackLazyQuery: lazy, cache: Config{}.newCache()}
					query := new(D.Msg)
					query.SetQuestion("host.example.", D.TypeA)
					if expired {
						old, _ := (&slowClient{ip: "192.0.2.9"}).ExchangeContext(context.Background(), query)
						r.cache.SetWithExpire(query.Question[0].String(), old, time.Now().Add(-time.Second))
					}
					start := time.Now()
					_, err := r.ExchangeContext(context.Background(), query.Copy())
					require.NoError(t, err)
					time.Sleep(time.Until(start.Add(3200 * time.Millisecond)))
					_, err = r.ExchangeContext(context.Background(), query.Copy())
					require.NoError(t, err)
					time.Sleep(time.Until(start.Add(5500 * time.Millisecond)))
					msg, expires, hit := getMsgFromCache(r.cache, query.Question[0])
					require.True(t, hit)
					require.Equal(t, []netip.Addr{netip.MustParseAddr(tt.ip)}, msgToIP(msg))
					require.Greater(t, time.Until(expires), 10*time.Second)
				})
			}
		}
	}
}

// Without a SOA record nothing is cached at first, which looks the same as a later address that
// is gone again.
func TestFallbackLateMainAfterCacheIsEmptied(t *testing.T) {
	for name, tt := range map[string]struct {
		size  int
		empty func(r *Resolver)
	}{
		"flushed": {0, func(r *Resolver) { r.ClearCache() }},
		"evicted": {1, func(r *Resolver) {
			other := new(D.Msg)
			other.SetQuestion("other.example.", D.TypeA)
			msg, _ := (&slowClient{ip: "192.0.2.3"}).ExchangeContext(context.Background(), other)
			putMsgToCache(r.cache, other.Question[0], msg)
		}},
	} {
		tt := tt
		for _, second := range []bool{false, true} { // whether another lookup was done before
			second := second
			if !second && tt.size != 0 {
				continue
			}
			t.Run(fmt.Sprintf("%s/second=%t", name, second), func(t *testing.T) {
				t.Parallel()
				main := &scriptedClient{answers: []*slowClient{{delay: 4 * time.Second, ip: "192.0.2.1"}, {ip: "192.0.2.2"}}}
				r := &Resolver{main: []dnsClient{main}, fallback: []dnsClient{&slowClient{noData: true, noSOA: true}}, cache: Config{CacheMaxSize: tt.size}.newCache()}
				query := new(D.Msg)
				query.SetQuestion("host.example.", D.TypeA)
				_, err := r.ExchangeContext(context.Background(), query.Copy())
				require.NoError(t, err)
				if second {
					msg, err := r.ExchangeContext(context.Background(), query.Copy())
					require.NoError(t, err)
					require.Equal(t, "192.0.2.2", msgToIP(msg)[0].String())
				}
				tt.empty(r)
				_, _, hit := getMsgFromCache(r.cache, query.Question[0])
				require.False(t, hit)
				time.Sleep(1500 * time.Millisecond)
				_, _, hit = getMsgFromCache(r.cache, query.Question[0])
				require.False(t, hit, "an old answer was cached")
			})
		}
	}
}
