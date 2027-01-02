package dns

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
)

type client struct {
	port   string
	host   string
	dialer *dnsDialer
	schema string
}

var _ dnsClient = (*client)(nil)

// Address implements dnsClient
func (c *client) Address() string {
	return fmt.Sprintf("%s://%s", c.schema, net.JoinHostPort(c.host, c.port))
}

func (c *client) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	network := "udp"
	if c.schema != "udp" {
		network = "tcp"
	}

	addr := net.JoinHostPort(c.host, c.port)
	conn, err := c.dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// When the server has several addresses, others are preferred after this one was silent.
	answers := N.NewAnswerWatch(func(answers bool) {
		if server, ok := conn.RemoteAddr().(*net.UDPAddr); ok {
			resolver.NoteAnswer(server.AddrPort().Addr(), answers)
		}
	})
	if network == "udp" {
		answers.Sent()
		defer answers.Check()
	}

	// miekg/dns ExchangeContext doesn't respond to context cancel.
	// this is a workaround
	type result struct {
		msg *D.Msg
		err error
	}
	ch := make(chan result, 1)
	go func() {
		dClient := &D.Client{
			UDPSize: 4096,
			Timeout: 5 * time.Second,
		}
		dConn := &D.Conn{
			Conn:    conn,
			UDPSize: dClient.UDPSize,
		}

		var stopResend func()
		if network == "udp" {
			stopResend = resendQuery(m, conn)
		}
		msg, _, err := dClient.ExchangeWithConn(m, dConn)
		if stopResend != nil {
			stopResend()
			if msg != nil {
				answers.Received(msg.Len())
			}
		}

		// Resolvers MUST resend queries over TCP if they receive a truncated UDP response (with TC=1 set)!
		if msg != nil && msg.Truncated && network == "udp" {
			network = "tcp"
			log.Debugln("[DNS] Truncated reply from %s:%s for %s over UDP, retrying over TCP", c.host, c.port, m.Question[0].String())
			var tcpConn net.Conn
			tcpConn, err = c.dialer.DialContext(ctx, network, addr)
			if err != nil {
				ch <- result{msg, err}
				return
			}
			defer tcpConn.Close()
			dConn.Conn = tcpConn
			msg, _, err = dClient.ExchangeWithConn(m, dConn)
		}

		ch <- result{msg, err}
	}()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case ret := <-ch:
		return ret.msg, ret.err
	}
}

// udpResendAfter is when a query without an answer is sent again. A single lost
// datagram would otherwise cost the whole timeout.
var udpResendAfter = []time.Duration{time.Second, 3 * time.Second}

// resendQuery repeats m on conn until the returned function is called. The ID
// stays the same, so the answer to any of the copies is accepted.
func resendQuery(m *D.Msg, conn net.Conn) (stop func()) {
	packed, err := m.Pack()
	if err != nil {
		return func() {} // the exchange reports it
	}
	start := time.Now()
	done := make(chan struct{})
	go func() {
		for _, after := range udpResendAfter {
			timer := time.NewTimer(time.Until(start.Add(after)))
			select {
			case <-done:
				timer.Stop()
				return
			case <-timer.C:
			}
			if _, err := conn.Write(packed); err != nil {
				return
			}
		}
	}()
	return func() { close(done) }
}

func (c *client) ResetConnection() {}

func newClient(addr string, resolver resolver.Resolver, netType string, params map[string]string, proxyAdapter C.ProxyAdapter, proxyName string) *client {
	host, port, _ := net.SplitHostPort(addr)
	c := &client{
		port:   port,
		host:   host,
		dialer: newDNSDialer(resolver, proxyAdapter, proxyName),
		schema: "udp",
	}
	if strings.HasPrefix(netType, "tcp") {
		c.schema = "tcp"
	}
	return c
}
