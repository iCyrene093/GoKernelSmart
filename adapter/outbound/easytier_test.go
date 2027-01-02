//go:build !no_easytier

package outbound

import (
	"net"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEasyTierUDPPort(t *testing.T) {
	used := map[string]bool{}
	pc, err := listenEasyTierPacket(func(network, address string) (net.PacketConn, error) {
		require.Equal(t, "udp4", network)
		port, err := strconv.Atoi(strings.TrimPrefix(address, ":"))
		require.NoError(t, err)
		require.GreaterOrEqual(t, port, easyTierMinUDPPort)
		require.LessOrEqual(t, port, 65535)
		require.False(t, used[address])
		used[address] = true
		if len(used) < 3 {
			return nil, syscall.EADDRINUSE
		}
		return net.ListenPacket("udp4", "127.0.0.1:0")
	})
	require.NoError(t, err)
	require.NoError(t, pc.Close())
	require.Len(t, used, 3)

	tried := 0
	_, err = listenEasyTierPacket(func(string, string) (net.PacketConn, error) {
		tried++
		return nil, syscall.EADDRINUSE
	})
	require.ErrorIs(t, err, syscall.EADDRINUSE)
	require.Equal(t, easyTierUDPPortsTried, tried)

	tried = 0
	_, err = listenEasyTierPacket(func(string, string) (net.PacketConn, error) {
		tried++
		return nil, net.ErrClosed
	})
	require.ErrorIs(t, err, net.ErrClosed)
	require.Equal(t, 1, tried)
}
