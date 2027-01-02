package tproxy

import (
	"errors"
	"net"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The unspecified address gives an IPv4 socket on a system without IPv6.
func TestSetsockoptBySocket(t *testing.T) {
	for _, network := range []string{"tcp", "tcp4"} {
		l, err := net.Listen(network, ":0")
		require.NoError(t, err)
		defer l.Close()
		rc, err := l.(*net.TCPListener).SyscallConn()
		require.NoError(t, err)
		if err = setsockopt(rc, ":0"); errors.Is(err, syscall.EPERM) {
			t.Skip("needs CAP_NET_ADMIN")
		}
		require.NoError(t, err, network)
	}
}
