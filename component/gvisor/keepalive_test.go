//go:build with_gvisor

package gvisor

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/gvisor/pkg/tcpip"
	"github.com/metacubex/gvisor/pkg/tcpip/adapters/gonet"
	"github.com/metacubex/gvisor/pkg/tcpip/header"
	"github.com/metacubex/gvisor/pkg/tcpip/link/loopback"
	"github.com/metacubex/gvisor/pkg/tcpip/network/ipv4"
	"github.com/metacubex/gvisor/pkg/tcpip/stack"
	"github.com/metacubex/gvisor/pkg/tcpip/transport/tcp"
	"github.com/stretchr/testify/require"
)

func TestEnableKeepAlive(t *testing.T) {
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol},
	})
	defer s.Close()
	require.Nil(t, s.CreateNIC(1, loopback.New()))
	address := tcpip.AddrFromSlice(netip.MustParseAddr("10.0.0.1").AsSlice())
	require.Nil(t, s.AddProtocolAddress(1, tcpip.ProtocolAddress{Protocol: ipv4.ProtocolNumber, AddressWithPrefix: address.WithPrefix()}, stack.AddressProperties{}))
	s.SetRouteTable([]tcpip.Route{{Destination: header.IPv4EmptySubnet, NIC: 1}})
	target := tcpip.FullAddress{NIC: 1, Addr: address, Port: 80}
	listener, err := gonet.ListenTCP(s, target, ipv4.ProtocolNumber)
	require.NoError(t, err)
	defer listener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := gonet.DialTCPWithBind(ctx, s, tcpip.FullAddress{NIC: 1, Addr: address}, target, ipv4.ProtocolNumber)
	require.NoError(t, err)
	defer conn.Close()
	endpoint := endpointOf(conn)
	require.NotNil(t, endpoint)
	require.False(t, endpoint.SocketOptions().GetKeepAlive())
	EnableKeepAlive(conn)
	require.True(t, endpoint.SocketOptions().GetKeepAlive())
	var idle tcpip.KeepaliveIdleOption
	var interval tcpip.KeepaliveIntervalOption
	require.Nil(t, endpoint.GetSockOpt(&idle))
	require.Nil(t, endpoint.GetSockOpt(&interval))
	require.Equal(t, keepAlivePeriod, time.Duration(idle))
	require.Equal(t, keepAlivePeriod, time.Duration(interval))
	EnableKeepAlive(nil)
}
