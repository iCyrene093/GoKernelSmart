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
	soaTTL   uint32 // 600 by default
	soaMin   uint32 // 600 by default
	rcode    int
	zeroTTL  string // "answer" or "extra"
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
	r.SetEdns0(1232, false)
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
			if c.soaTTL != 0 {
				r.Ns[0].Header().Ttl = c.soaTTL
			}
			if c.soaMin != 0 {
				r.Ns[0].(*D.SOA).Minttl = c.soaMin
			}
		}
	} else if c.ip == "" {
		r.Rcode = D.RcodeNameError
	} else {
		r.Answer = []D.RR{&D.A{Hdr: D.RR_Header{Name: m.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 60}, A: net.ParseIP(c.ip)}}
		switch c.zeroTTL {
		case "answer":
			r.Answer[0].Header().Ttl = 0
		case "extra":
			r.Extra = append(r.Extra, &D.A{Hdr: D.RR_Header{Name: "ns.example.", Rrtype: D.TypeA, Class: D.ClassINET}, A: net.ParseIP("192.0.2.53")})
		}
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

// An answer that may not be cached didn't replace an expired one there, which was used again
// and again then.
func TestFallbackAnswerWithoutTTL(t *testing.T) {
	const slow = 3500 * time.Millisecond
	for name, tt := range map[string]struct {
		first *slowClient
		delay time.Duration // of the main servers from then on
		old   string        // cached before
		stale string        // still the answer once after that
	}{
		"recovered":   {&slowClient{delay: slow, ip: "192.0.2.1"}, 0, "", "192.0.2.2"},
		"failed":      {&slowClient{err: errors.New("fail")}, 0, "", "192.0.2.2"},
		"takes a bit": {&slowClient{err: errors.New("fail")}, time.Second, "", ""},
		"stays slow":  {&slowClient{delay: slow, ip: "192.0.2.2"}, slow, "", "192.0.2.2"},
		"new address": {&slowClient{ip: "192.0.2.2"}, 0, "192.0.2.9", "192.0.2.2"},
	} {
		for _, algorithm := range []string{"lru", "arc"} {
			for _, lazy := range []bool{false, true} {
				for _, zero := range []string{"answer", "extra"} {
					algorithm, lazy, zero, tt := algorithm, lazy, zero, tt
					t.Run(fmt.Sprintf("%s/%s/lazy=%t/%s", name, algorithm, lazy, zero), func(t *testing.T) {
						t.Parallel()
						main := &scriptedClient{answers: []*slowClient{{delay: tt.first.delay, err: tt.first.err, ip: tt.first.ip, zeroTTL: zero}}}
						for i := 0; i < 20; i++ {
							main.answers = append(main.answers, &slowClient{delay: tt.delay, ip: "192.0.2.2", zeroTTL: zero})
						}
						r := &Resolver{main: []dnsClient{main}, fallback: []dnsClient{&slowClient{noData: true}}, fallbackLazyQuery: lazy, cache: Config{CacheAlgorithm: algorithm}.newCache()}
						query := new(D.Msg)
						query.SetQuestion("host.example.", D.TypeA)
						key := query.Question[0].String()
						expire := func() {
							if msg, _, hit := r.cache.GetWithExpire(key); hit {
								r.cache.SetWithExpire(key, msg, time.Now().Add(-2*time.Second))
							}
						}
						lookup := func() string {
							msg, err := r.ExchangeContext(context.Background(), query.Copy())
							require.NoError(t, err)
							if ips := msgToIP(msg); len(ips) > 0 {
								return ips[0].String()
							}
							return ""
						}
						if tt.old != "" {
							old, _ := (&slowClient{ip: tt.old}).ExchangeContext(context.Background(), query)
							r.cache.SetWithExpire(key, old, time.Now())
							expire()
						}
						settle := tt.delay + 200*time.Millisecond // until what goes on in the background is done
						if tt.first.delay > tt.delay {
							settle = tt.first.delay + 200*time.Millisecond
						}
						require.Equal(t, tt.old, lookup())
						time.Sleep(settle)
						expire()
						require.Equal(t, tt.stale, lookup())
						time.Sleep(settle)
						for i := 0; i < 2; i++ {
							expire()
							require.Equal(t, "192.0.2.2", lookup(), i)
							time.Sleep(20 * time.Millisecond)
						}
					})
				}
			}
		}
	}
}

// An expired answer without a record must not cost more than a moment while the servers are
// down, and an expired address nothing.
func TestExpiredAnswerWhileServersAreDown(t *testing.T) {
	for name, tt := range map[string]struct {
		old  *slowClient
		wait time.Duration
	}{
		"address":   {&slowClient{ip: "192.0.2.1"}, 0},
		"no record": {&slowClient{noData: true}, expiredPatience},
	} {
		tt := tt
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := &Resolver{main: []dnsClient{&slowClient{delay: time.Hour}}, cache: Config{}.newCache()}
			query := new(D.Msg)
			query.SetQuestion("host.example.", D.TypeA)
			old, _ := tt.old.ExchangeContext(context.Background(), query)
			r.cache.SetWithExpire(query.Question[0].String(), old, time.Now().Add(-2*time.Second))
			start := time.Now()
			msg, err := r.ExchangeContext(context.Background(), query)
			require.NoError(t, err)
			require.Equal(t, len(old.Answer), len(msg.Answer))
			require.GreaterOrEqual(t, time.Since(start), tt.wait)
			require.Less(t, time.Since(start), tt.wait+300*time.Millisecond)
		})
	}
}

// An error of the servers tells nothing about the name.
func TestErrorKeepsExpiredAddress(t *testing.T) {
	r := &Resolver{main: []dnsClient{&slowClient{rcode: D.RcodeNotImplemented}}, cache: Config{}.newCache()}
	query := new(D.Msg)
	query.SetQuestion("host.example.", D.TypeA)
	old, _ := (&slowClient{ip: "192.0.2.1"}).ExchangeContext(context.Background(), query)
	r.cache.SetWithExpire(query.Question[0].String(), old, time.Now().Add(-2*time.Second))
	for i := 0; i < 3; i++ {
		msg, err := r.ExchangeContext(context.Background(), query.Copy())
		require.NoError(t, err)
		require.Len(t, msg.Answer, 1)
		time.Sleep(50 * time.Millisecond)
	}
}

// The fallback servers may allow to cache it for longer than the main ones.
func TestFallbackNoDataUsesTTLOfMain(t *testing.T) {
	for _, delay := range []time.Duration{0, 3500 * time.Millisecond} {
		delay := delay
		t.Run(delay.String(), func(t *testing.T) {
			t.Parallel()
			main := &slowClient{delay: delay, noData: true, soaTTL: 30}
			r := &Resolver{main: []dnsClient{main}, fallback: []dnsClient{&slowClient{noData: true}}, cache: Config{}.newCache()}
			query := new(D.Msg)
			query.SetQuestion("host.example.", D.TypeA)
			_, err := r.ExchangeContext(context.Background(), query)
			require.NoError(t, err)
			time.Sleep(delay / 3)
			_, expires, hit := getMsgFromCache(r.cache, query.Question[0])
			require.True(t, hit)
			require.InDelta(t, 30, time.Until(expires).Seconds(), 3)
		})
	}
}

// RFC 2308: it's the lower one of the TTL and the MINIMUM field of the SOA record.
func TestNoDataUsesMinimumOfSOA(t *testing.T) {
	const slow = 3500 * time.Millisecond
	for name, tt := range map[string]struct {
		main, fallback *slowClient
		ttl            float64
	}{
		"no fallback":    {&slowClient{noData: true, soaMin: 30}, nil, 30},
		"unknown name":   {&slowClient{nxDomain: true, soaMin: 30}, nil, 30},
		"lower TTL":      {&slowClient{noData: true, soaTTL: 30}, nil, 30},
		"of main":        {&slowClient{noData: true, soaMin: 30}, &slowClient{noData: true}, 30},
		"of fallback":    {&slowClient{noData: true}, &slowClient{noData: true, soaMin: 30}, 30},
		"of late main":   {&slowClient{delay: slow, nxDomain: true, soaMin: 30}, &slowClient{noData: true}, 30},
		"only fallback":  {&slowClient{err: errors.New("fail")}, &slowClient{noData: true, soaMin: 3}, 3},
		"with an answer": {&slowClient{ip: "192.0.2.1", soaMin: 30}, nil, 60},
	} {
		for _, algorithm := range []string{"lru", "arc"} {
			algorithm, tt := algorithm, tt
			t.Run(name+"/"+algorithm, func(t *testing.T) {
				t.Parallel()
				r := &Resolver{main: []dnsClient{tt.main}, cache: Config{CacheAlgorithm: algorithm}.newCache()}
				if tt.fallback != nil {
					r.fallback = []dnsClient{tt.fallback}
				}
				query := new(D.Msg)
				query.SetQuestion("host.example.", D.TypeA)
				_, err := r.ExchangeContext(context.Background(), query)
				require.NoError(t, err)
				time.Sleep(tt.main.delay / 3)
				_, expires, hit := getMsgFromCache(r.cache, query.Question[0])
				require.True(t, hit)
				left := time.Until(expires).Seconds() // it's stored in whole seconds
				require.LessOrEqual(t, left, tt.ttl)
				require.Greater(t, left, tt.ttl-3)
				msg, err := r.ExchangeContext(context.Background(), query)
				require.NoError(t, err)
				for _, rr := range append(msg.Answer, msg.Ns...) {
					require.LessOrEqual(t, float64(rr.Header().Ttl), tt.ttl)
				}
			})
		}
	}
}

// A late address that wasn't meant to be cached is only for those who ask again soon.
func TestFallbackLateAnswerWithoutTTLIsReplaced(t *testing.T) {
	const slow = 3500 * time.Millisecond
	for name, tt := range map[string]struct {
		then *slowClient
		want string
	}{
		"moved":        {&slowClient{ip: "192.0.2.2", zeroTTL: "answer"}, "192.0.2.2"},
		"now cached":   {&slowClient{ip: "192.0.2.2"}, "192.0.2.2"},
		"still slow":   {&slowClient{ip: "192.0.2.2", zeroTTL: "answer", delay: slow}, "192.0.2.1"},
		"main fails":   {&slowClient{err: errors.New("fail")}, ""},
		"name is gone": {&slowClient{nxDomain: true}, ""},
	} {
		for _, algorithm := range []string{"lru", "arc"} {
			for _, zero := range []string{"answer", "extra"} {
				algorithm, zero, tt := algorithm, zero, tt
				t.Run(name+"/"+algorithm+"/"+zero, func(t *testing.T) {
					t.Parallel()
					main := &scriptedClient{answers: []*slowClient{{delay: slow, ip: "192.0.2.1", zeroTTL: zero}, tt.then}}
					r := &Resolver{main: []dnsClient{main}, fallback: []dnsClient{&slowClient{noData: true}}, cache: Config{CacheAlgorithm: algorithm}.newCache()}
					query := new(D.Msg)
					query.SetQuestion("host.example.", D.TypeA)
					lookup := func() (*D.Msg, string) {
						msg, err := r.ExchangeContext(context.Background(), query.Copy())
						require.NoError(t, err)
						if ips := msgToIP(msg); len(ips) > 0 {
							return msg, ips[0].String()
						}
						return msg, ""
					}
					_, ip := lookup()
					require.Empty(t, ip)
					time.Sleep(700 * time.Millisecond)
					msg, ip := lookup() // soon enough
					require.Equal(t, "192.0.2.1", ip)
					require.Zero(t, msg.Answer[0].Header().Ttl)
					require.Nil(t, msg.IsEdns0())
					key := query.Question[0].String()
					cached, _, _ := r.cache.GetWithExpire(key)
					r.cache.SetWithExpire(key, cached, time.Now().Add(-2*time.Second))
					start := time.Now()
					_, ip = lookup()
					require.Equal(t, tt.want, ip)
					require.Less(t, time.Since(start), expiredPatience+300*time.Millisecond)
				})
			}
		}
	}
}
