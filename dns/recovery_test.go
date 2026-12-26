package dns

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestClientResendsLostQuery(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer pc.Close()

	go func() {
		buf := make([]byte, 4096)
		for i := 0; ; i++ {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if i == 0 {
				continue // lost
			}
			q := new(D.Msg)
			if q.Unpack(buf[:n]) != nil {
				continue
			}
			resp := new(D.Msg)
			resp.SetReply(q)
			packed, _ := resp.Pack()
			_, _ = pc.WriteTo(packed, addr)
		}
	}()

	c := newClient(pc.LocalAddr().String(), nil, "udp", nil, nil, "")
	m := new(D.Msg)
	m.SetQuestion("example.com.", D.TypeA)
	start := time.Now()
	resp, err := c.ExchangeContext(context.Background(), m)
	require.NoError(t, err)
	require.Equal(t, m.Id, resp.Id)
	require.Less(t, time.Since(start), 3*time.Second)
}

type flakyPacketConn struct {
	net.PacketConn
	errs chan error
}

func (c *flakyPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	select {
	case err := <-c.errs:
		return 0, nil, err
	default:
		return c.PacketConn.ReadFrom(p)
	}
}

func TestUDPServerSurvivesReadError(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	flaky := &flakyPacketConn{PacketConn: pc, errs: make(chan error, 2)}
	flaky.errs <- errors.New("message too long")
	flaky.errs <- errors.New("message too long")

	server := &D.Server{
		PacketConn:     flaky,
		UDPSize:        udpReadSize,
		DecorateReader: newUDPReader,
		Handler: D.HandlerFunc(func(w D.ResponseWriter, r *D.Msg) {
			resp := new(D.Msg)
			resp.SetReply(r)
			_ = w.WriteMsg(resp)
		}),
	}
	stopped := make(chan error, 1)
	go func() { stopped <- server.ActivateAndServe() }()

	m := new(D.Msg)
	m.SetQuestion("example.com.", D.TypeA)
	_, _, err = (&D.Client{Timeout: 3 * time.Second}).Exchange(m, pc.LocalAddr().String())
	require.NoError(t, err)

	require.NoError(t, server.Shutdown())
	require.NoError(t, <-stopped)
}

func TestNetworkChangeExpiresServers(t *testing.T) {
	s := newSystemClient()
	s.lastFlush = time.Now()
	s.expire(systemDnsRetryTime)
	require.False(t, s.lastFlush.IsZero(), "just read")
	s.lastFlush = time.Now().Add(-systemDnsRetryTime)
	s.expire(systemDnsRetryTime)
	require.True(t, s.lastFlush.IsZero())
	s.lastFlush = time.Now()
	s.ResetConnection()
	require.True(t, s.lastFlush.IsZero())

	d := newDHCPClient("lo")
	d.ifaceAddr = netip.MustParsePrefix("192.0.2.1/24")
	d.ifaceInvalidate = time.Now().Add(IfaceTTL)
	d.dnsInvalidate = time.Now().Add(DHCPTTL)
	d.ResetConnection()
	require.True(t, d.ifaceInvalidate.IsZero())
	require.True(t, d.dnsInvalidate.IsZero())
}
