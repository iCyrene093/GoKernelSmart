package inbound_test

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"

	"github.com/stretchr/testify/assert"
)

func TestInboundShadowQuic(t *testing.T) {
	for _, test := range []struct {
		name    string
		version string
	}{
		{name: "v1", version: "v1"},
		{name: "v2", version: "v2"},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			testInboundShadowQuic(t, test.version)
		})
	}
}

func testInboundShadowQuic(t *testing.T, version string) {
	const username = "shadowquic-user"
	const password = "shadowquic-password"

	inboundOptions := inbound.ShadowQuicOption{
		BaseOption: inbound.BaseOption{
			NameStr: "shadowquic_inbound",
			Listen:  "127.0.0.1",
			Port:    "0",
		},
		ALPN:                 []string{"h3"},
		QUICVersions:         []string{version},
		ZeroRTT:              true,
		MaxIdleTime:          30000,
		MaxDatagramFrameSize: 1400,
		Users:                []inbound.ShadowQuicUser{{Username: username, Password: password}},
		JLSUpstream:          inbound.ShadowQuicJLSUpstream{Addr: "127.0.0.1:1"},
	}
	in, err := inbound.NewShadowQuic(&inboundOptions)
	if !assert.NoError(t, err) {
		return
	}

	tunnel := NewHttpTestTunnel()
	defer tunnel.Close()
	tunnel.HandleUDPPacketFn = func(packet C.UDPPacket, metadata *C.Metadata) {
		packet.Drop()
		t.Errorf("authenticated ShadowQUIC connection unexpectedly accessed JLS upstream %s", metadata.RemoteAddress())
	}

	if !assert.NoError(t, in.Listen(tunnel)) {
		return
	}
	defer in.Close()

	addrPort, err := netip.ParseAddrPort(in.Address())
	if !assert.NoError(t, err) {
		return
	}

	outboundOptions := outbound.ShadowQuicOption{
		Name:                 "shadowquic_outbound",
		Server:               addrPort.Addr().String(),
		Port:                 int(addrPort.Port()),
		ALPN:                 []string{"h3"},
		QUICVersions:         []string{version},
		ZeroRTT:              true,
		MaxDatagramFrameSize: 1400,
		Username:             username,
		Password:             password,
	}
	outboundOptions.DialerForAPI = tunnel.NewDialer()
	outboundOptions.TunnelForAPI = tunnel
	out, err := outbound.NewShadowQuic(outboundOptions)
	if !assert.NoError(t, err) {
		return
	}
	defer out.Close()

	tunnel.DoTest(t, out)
}

// A single packet with an unknown connection ID must not hand the client over to the
// camouflage server.
func TestInboundShadowQuicStrayPacket(t *testing.T) {
	in, err := inbound.NewShadowQuic(&inbound.ShadowQuicOption{
		BaseOption:  inbound.BaseOption{NameStr: "shadowquic_inbound", Listen: "127.0.0.1", Port: "0"},
		ALPN:        []string{"h3"},
		Users:       []inbound.ShadowQuicUser{{Username: "user", Password: "password"}},
		JLSUpstream: inbound.ShadowQuicJLSUpstream{Addr: "127.0.0.1:1"},
	})
	if !assert.NoError(t, err) {
		return
	}
	var forwarded atomic.Int32
	tunnel := &TestTunnel{
		HandleTCPConnFn: func(conn net.Conn, _ *C.Metadata) {
			defer conn.Close()
			_, _ = io.Copy(conn, conn)
		},
		HandleUDPPacketFn: func(packet C.UDPPacket, _ *C.Metadata) {
			forwarded.Add(1)
			packet.Drop()
		},
		CloseFn: func() error { return nil },
	}
	if !assert.NoError(t, in.Listen(tunnel)) {
		return
	}
	defer in.Close()

	// relays packets between the client and the server
	server, err := net.Dial("udp", in.Address())
	if !assert.NoError(t, err) {
		return
	}
	defer server.Close()
	relay, err := net.ListenPacket("udp", "127.0.0.1:0")
	if !assert.NoError(t, err) {
		return
	}
	defer relay.Close()
	var client atomic.Value
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, err := relay.ReadFrom(buf)
			if err != nil {
				return
			}
			client.Store(addr)
			_, _ = server.Write(buf[:n])
		}
	}()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, err := server.Read(buf)
			if err != nil {
				return
			}
			_, _ = relay.WriteTo(buf[:n], client.Load().(net.Addr))
		}
	}()

	out, err := outbound.NewShadowQuic(outbound.ShadowQuicOption{
		Name:     "shadowquic_outbound",
		Server:   "127.0.0.1",
		Port:     relay.LocalAddr().(*net.UDPAddr).Port,
		ALPN:     []string{"h3"},
		Username: "user",
		Password: "password",
	})
	if !assert.NoError(t, err) {
		return
	}
	defer out.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := out.DialContext(ctx, &C.Metadata{NetWork: C.TCP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 80})
	if !assert.NoError(t, err) {
		return
	}
	defer conn.Close()
	for i := 0; i < 5; i++ {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = conn.Write([]byte("hello"))
		if !assert.NoError(t, err) {
			return
		}
		buf := make([]byte, 5)
		_, err = io.ReadFull(conn, buf)
		if !assert.NoError(t, err, "after %d stray packets", i) {
			return
		}
		stray := make([]byte, 60)
		stray[0] = 0x40
		_, _ = server.Write(stray)
		time.Sleep(50 * time.Millisecond)
	}
	assert.NotZero(t, forwarded.Load(), "camouflage is off")
}
