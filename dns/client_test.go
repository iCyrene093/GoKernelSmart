package dns

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/trie"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

// Each query picks an address of the server, and must not pick a dead one again and again.
func TestClientAvoidsSilentAddress(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	port := server.LocalAddr().(*net.UDPAddr).Port
	silent, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.2", strconv.Itoa(port)))
	if err != nil {
		t.Skip(err) // no other loopback address on this system
	}
	defer silent.Close()
	dnsServer := &D.Server{PacketConn: server, Handler: D.HandlerFunc(func(w D.ResponseWriter, m *D.Msg) {
		_ = w.WriteMsg(new(D.Msg).SetReply(m))
	})}
	go dnsServer.ActivateAndServe()
	defer dnsServer.Shutdown()

	value, err := resolver.NewHostValue([]string{"127.0.0.1", "127.0.0.2"})
	require.NoError(t, err)
	tree := trie.New[resolver.HostValue]()
	require.NoError(t, tree.Insert("dns.test", value))
	hosts := resolver.DefaultHosts
	resolver.DefaultHosts = resolver.NewHosts(tree)
	resolver.ResetUnreachable()
	defer func() {
		resolver.DefaultHosts = hosts
		resolver.ResetUnreachable()
	}()

	c := newClient(net.JoinHostPort("dns.test", strconv.Itoa(port)), nil, "", nil, nil, "")
	exchange := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2100*time.Millisecond)
		defer cancel()
		_, err := c.ExchangeContext(ctx, new(D.Msg).SetQuestion("a.test.", D.TypeA))
		return err
	}
	for i := 0; i < 30; i++ {
		if exchange() != nil { // the silent one, once
			break
		}
	}
	for i := 0; i < 30; i++ {
		require.NoError(t, exchange())
	}
}
