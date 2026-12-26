package listener

import (
	"testing"

	LC "github.com/metacubex/mihomo/listener/config"

	"github.com/stretchr/testify/require"
)

func TestPatchTunnelProxyNameWithSlash(t *testing.T) {
	tunnels := []LC.Tunnel{{Network: []string{"tcp", "udp"}, Address: "127.0.0.1:0", Target: "127.0.0.1:1", Proxy: "US/A/1"}}
	defer PatchTunnel(nil, nil)
	PatchTunnel(tunnels, nil)
	require.Len(t, tunnelTCPListeners, 1)
	var key string
	for key = range tunnelTCPListeners {
	}
	old := tunnelTCPListeners[key]
	require.NotNil(t, old)
	PatchTunnel(tunnels, nil) // unchanged by a reload
	require.Same(t, old, tunnelTCPListeners[key])
	PatchTunnel(nil, nil)
	require.Empty(t, tunnelTCPListeners)
	require.Empty(t, tunnelUDPListeners)
}
