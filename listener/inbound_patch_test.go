package listener

import (
	"net"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"

	"github.com/stretchr/testify/require"
)

// A listener that can take over the new config keeps running, any other change makes
// room for the new one first.
func TestPatchInboundListenersUpdate(t *testing.T) {
	probe, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(probe.LocalAddr().String())
	require.NoError(t, err)
	_ = probe.Close()

	patch := func(users map[string]string, mtu int) C.InboundListener {
		l, err := inbound.NewTsubasa(&inbound.TsubasaOption{
			BaseOption: inbound.BaseOption{NameStr: "in", Listen: "127.0.0.1", Port: port},
			Users:      users,
			MTU:        mtu,
		})
		require.NoError(t, err)
		PatchInboundListeners(map[string]C.InboundListener{"in": l}, nil, true)
		return l
	}
	defer PatchInboundListeners(nil, nil, true)

	first := patch(map[string]string{"a": "password-a"}, 0)
	require.Same(t, first, inboundListeners["in"])

	users := map[string]string{"a": "password-a", "b": "password-b"}
	second := patch(users, 0)
	require.Same(t, first, inboundListeners["in"])
	require.True(t, first.Config().Equal(second.Config()))
	require.NotEmpty(t, first.Address())

	third := patch(users, 1300)
	require.Same(t, third, inboundListeners["in"])
	require.Empty(t, first.Address())
	require.NotEmpty(t, third.Address())
}
