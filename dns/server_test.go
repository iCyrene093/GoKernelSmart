package dns

import (
	"context"
	"net"
	"testing"
	"time"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type serviceFunc func(ctx context.Context, msg *D.Msg) (*D.Msg, error)

func (f serviceFunc) ServeMsg(ctx context.Context, msg *D.Msg) (*D.Msg, error) { return f(ctx, msg) }

type plainListenConfig struct{ net.ListenConfig }

func TestServerListensAgain(t *testing.T) {
	oldDelays := listenRetryDelays
	listenRetryDelays = []time.Duration{20 * time.Millisecond}
	defer func() { listenRetryDelays = oldDelays }()
	defer ReCreateServer("", nil, nil)

	// another server has the port at first
	other, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := other.Addr().String()
	otherUDP, err := net.ListenPacket("udp", addr)
	require.NoError(t, err)

	service := serviceFunc(func(_ context.Context, msg *D.Msg) (*D.Msg, error) {
		return new(D.Msg).SetReply(msg), nil
	})
	resolves := func(network string) bool {
		client := &D.Client{Net: network, Timeout: 100 * time.Millisecond}
		_, _, err := client.Exchange(new(D.Msg).SetQuestion("example.com.", D.TypeA), addr)
		return err == nil
	}
	ReCreateServer(addr, &plainListenConfig{}, service)
	require.False(t, resolves("udp"))

	require.NoError(t, otherUDP.Close())
	require.Eventually(t, func() bool { return resolves("udp") }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond) // what works stays during more attempts
	require.True(t, resolves("udp"))
	require.NoError(t, other.Close())
	require.Eventually(t, func() bool { return resolves("tcp") }, 5*time.Second, 10*time.Millisecond)
	require.True(t, resolves("udp"))

	// no attempt may bring back a server that isn't wanted anymore
	other, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr = other.Addr().String()
	ReCreateServer(addr, &plainListenConfig{}, service)
	ReCreateServer("", nil, nil)
	require.NoError(t, other.Close())
	time.Sleep(100 * time.Millisecond)
	require.False(t, resolves("udp"))
	require.False(t, resolves("tcp"))
}
