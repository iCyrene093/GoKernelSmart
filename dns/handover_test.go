package dns

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type delayedAnswer struct {
	calls            atomic.Int32
	entered, release chan struct{}
}

func (*delayedAnswer) Address() string  { return "local" }
func (*delayedAnswer) ResetConnection() {}
func (c *delayedAnswer) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	ip := "192.0.2.2"
	if c.calls.Add(1) == 1 {
		close(c.entered)
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		ip = "192.0.2.1"
	}
	a := new(D.Msg).SetReply(m)
	a.Answer = []D.RR{&D.A{Hdr: D.RR_Header{Name: m.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 600}, A: net.ParseIP(ip)}}
	return a, nil
}

func TestHandoverCache(t *testing.T) {
	c := &delayedAnswer{entered: make(chan struct{}), release: make(chan struct{})}
	r := NewResolverFromClient(c)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	lookup := func() string {
		ips, err := r.LookupIPv4(ctx, "internal.example")
		if err != nil {
			return err.Error()
		}
		return ips[0].String()
	}
	old := make(chan string, 1)
	go func() { old <- lookup() }()
	select {
	case <-c.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	r.ResetConnection()
	require.Equal(t, "192.0.2.2", lookup())
	close(c.release)
	require.Equal(t, "192.0.2.1", <-old)
	require.Equal(t, "192.0.2.2", lookup())
	require.EqualValues(t, 2, c.calls.Load())
}

func TestHandoverDoTInFlight(t *testing.T) {
	c := &dnsOverTLS{}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c.connections.PushBack(client)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, server.SetDeadline(time.Now().Add(3*time.Second)))
	done := make(chan error, 1)
	go func() {
		_, err := c.ExchangeContext(ctx, new(D.Msg).SetQuestion("internal.example.", D.TypeA))
		done <- err
	}()
	d := &D.Conn{Conn: server}
	q, err := d.ReadMsg()
	require.NoError(t, err)
	c.ResetConnection()
	require.NoError(t, d.WriteMsg(new(D.Msg).SetReply(q)))
	require.NoError(t, <-done)
	c.access.Lock()
	defer c.access.Unlock()
	require.Zero(t, c.connections.Len(), "old transport was returned to pool after reset")
}

func TestHandoverDoTLateTimeout(t *testing.T) {
	c := &dnsOverTLS{}
	borrowed := c.generation + 1
	c.ResetConnection()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c.connections.PushBack(client)

	c.resetPool(borrowed)
	require.Equal(t, 1, c.connections.Len(), "old timeout drained the replacement pool")
	c.resetPool(c.generation + 1)
	require.Zero(t, c.connections.Len())
}

func TestHandoverCachedAnswers(t *testing.T) {
	for _, algorithm := range []string{"lru", "arc"} {
		for name, old := range map[string]*slowClient{
			"address":  {ip: "192.0.2.1"},
			"negative": {nxDomain: true},
		} {
			t.Run(algorithm+"/"+name, func(t *testing.T) {
				c := &scriptedClient{answers: []*slowClient{old, {ip: "192.0.2.2"}}}
				r := NewResolverFromClient(c)
				r.cache = Config{CacheAlgorithm: algorithm}.newCache()
				lookup := func() string {
					ips, err := r.LookupIPv4(context.Background(), "internal.example")
					if err != nil {
						return ""
					}
					return ips[0].String()
				}
				require.Equal(t, old.ip, lookup())
				r.ResetConnection()
				require.Equal(t, old.ip, lookup())
				require.EqualValues(t, 1, c.calls.Load(), "same network")
				// Mark the cached answer as belonging to a previous network
				// without changing the interface for other tests.
				r.network = time.Now().Add(-time.Hour)
				require.Equal(t, "192.0.2.2", lookup())
				require.Equal(t, "192.0.2.2", lookup())
				require.EqualValues(t, 2, c.calls.Load())
			})
		}
	}
}
