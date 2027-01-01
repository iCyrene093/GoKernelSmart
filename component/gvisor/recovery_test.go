//go:build with_gvisor

package gvisor

import (
	"net/netip"
	"reflect"
	"testing"

	"github.com/metacubex/gvisor/pkg/tcpip"
	"github.com/metacubex/gvisor/pkg/tcpip/stack"
	"github.com/metacubex/gvisor/pkg/tcpip/transport/tcp"
	tun "github.com/metacubex/sing-tun"
	wireguard "github.com/metacubex/sing-wireguard"
	"github.com/stretchr/testify/require"
)

func recoveryOf(t *testing.T, owner any) tcpip.TCPRecovery {
	s := stackOf(owner)
	require.NotNil(t, s)
	var recovery tcpip.TCPRecovery
	require.Nil(t, s.TransportProtocolOption(tcp.ProtocolNumber, &recovery))
	return recovery
}

func TestDisableRACK(t *testing.T) {
	device, err := wireguard.NewStackDevice([]netip.Prefix{netip.MustParsePrefix("10.0.0.1/24")}, 1400)
	require.NoError(t, err)
	defer device.Close()
	require.NotZero(t, recoveryOf(t, device))
	DisableRACK(device)
	require.Zero(t, recoveryOf(t, device))
}

// A TUN device gets its stack when it is started, so look only at its field.
func TestDisableRACKOfTun(t *testing.T) {
	field, ok := reflect.TypeOf(tun.GVisor{}).FieldByName("stack")
	require.True(t, ok)
	require.Equal(t, reflect.TypeOf((*stack.Stack)(nil)), field.Type)

	DisableRACK(&tun.GVisor{})
	DisableRACK(&struct{ stack any }{})
	DisableRACK(nil)
}
