package dns

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type slowClient struct {
	delay  time.Duration
	ip     string // none for NXDOMAIN unless noData is set
	noData bool
	err    error
}

func (c *slowClient) Address() string  { return "slow" }
func (c *slowClient) ResetConnection() {}
func (c *slowClient) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	select {
	case <-time.After(c.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if c.err != nil {
		return nil, c.err
	}
	r := new(D.Msg)
	r.SetReply(m)
	if c.noData {
		r.Ns = []D.RR{&D.SOA{Hdr: D.RR_Header{Name: "example.", Rrtype: D.TypeSOA, Class: D.ClassINET, Ttl: 600}, Minttl: 600}}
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
		main, fallback slowClient
		ip             string // none for an error or NXDOMAIN
		min, max       time.Duration
	}{
		"main answers":            {slowClient{ip: "192.0.2.1"}, slowClient{ip: "192.0.2.2"}, "192.0.2.1", 0, time.Second},
		"main is slow":            {slowClient{ip: "192.0.2.1", delay: time.Second}, slowClient{ip: "192.0.2.2"}, "192.0.2.1", time.Second, 2 * time.Second},
		"main is polluted":        {slowClient{ip: "192.0.2.66"}, slowClient{ip: "192.0.2.2"}, "192.0.2.2", 0, time.Second},
		"main fails":              {slowClient{err: fail}, slowClient{ip: "192.0.2.2"}, "192.0.2.2", 0, time.Second},
		"main is silent":          {slowClient{delay: never}, slowClient{ip: "192.0.2.2"}, "192.0.2.2", mainPatience, 3 * time.Second},
		"both are slow":           {slowClient{delay: never}, slowClient{ip: "192.0.2.2", delay: 3 * time.Second / 2}, "192.0.2.2", mainPatience, 4 * time.Second},
		"only main knows it":      {slowClient{ip: "192.0.2.1", delay: 5 * time.Second / 2}, slowClient{}, "192.0.2.1", 0, 3 * time.Second},
		"main late, fallback off": {slowClient{ip: "192.0.2.1", delay: 5 * time.Second / 2}, slowClient{err: fail}, "192.0.2.1", 0, 3 * time.Second},
		"both are silent":         {slowClient{delay: never}, slowClient{delay: never}, "", 4 * time.Second, 6 * time.Second},
	} {
		tt := tt
		for _, lazy := range []bool{false, true} {
			lazy := lazy
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := &Resolver{main: []dnsClient{&tt.main}, fallback: []dnsClient{&tt.fallback}, fallbackLazyQuery: lazy, fallbackIPFilters: []C.IpMatcher{pollutedIP{}}}
				query := new(D.Msg)
				query.SetQuestion("example.com.", D.TypeA)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				start := time.Now()
				msg, err := r.ipExchange(ctx, query)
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
