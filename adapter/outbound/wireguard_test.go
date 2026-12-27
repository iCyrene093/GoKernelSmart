package outbound

import (
	"fmt"
	"testing"
	"time"

	"github.com/metacubex/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func TestWireGuardHandshakeExpired(t *testing.T) {
	now := time.Now()
	state := func(ages ...int) string {
		s := "listen_port=0\n"
		for _, age := range ages {
			s += fmt.Sprintf("public_key=00\nlast_handshake_time_sec=%d\nlast_handshake_time_nsec=0\n", now.Unix()-int64(age))
		}
		return s
	}
	require.False(t, wireGuardHandshakeExpired("", now))
	require.False(t, wireGuardHandshakeExpired(state(100), now))
	require.True(t, wireGuardHandshakeExpired(state(200), now))
	require.True(t, wireGuardHandshakeExpired(state(1, 200), now))
	require.True(t, wireGuardHandshakeExpired(state(-3600), now), "the clock was set back")
	require.True(t, wireGuardHandshakeExpired("last_handshake_time_sec=0\n", now))
}

func TestWireGuardCanRecoverServerAddr(t *testing.T) {
	single := func(host string) *WireGuard {
		return &WireGuard{connectAddr: metadata.ParseSocksaddrHostPort(host, 1)}
	}
	require.True(t, single("example.com").canRecoverServerAddr())
	require.False(t, single("192.0.2.1").canRecoverServerAddr())

	w := &WireGuard{option: WireGuardOption{Peers: []WireGuardPeerOption{{Server: "192.0.2.1"}, {Server: "example.com"}}}}
	require.True(t, w.canRecoverServerAddr())
	w.option.Peers[0].Reserved = []uint8{1, 2, 3}
	require.False(t, w.canRecoverServerAddr())
}
