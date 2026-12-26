package listener

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFailedListenerIsRetried(t *testing.T) {
	old := listenRetryDelays
	listenRetryDelays = []time.Duration{20 * time.Millisecond}
	defer func() { listenRetryDelays = old }()
	SetAllowLan(false)

	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer blocker.Close()
	port := blocker.Addr().(*net.TCPAddr).Port
	var retry Retry
	defer ReCreateHTTP(0, nil)
	defer retry.Stop()
	reachable := func() bool {
		httpMux.Lock()
		defer httpMux.Unlock()
		return httpListener != nil
	}

	retry.Run(func() { ReCreateHTTP(port, nil) })
	time.Sleep(100 * time.Millisecond)
	require.False(t, reachable())
	require.NoError(t, blocker.Close())
	require.Eventually(t, reachable, 5*time.Second, 10*time.Millisecond)

	other, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	otherPort := other.Addr().(*net.TCPAddr).Port
	retry.Run(func() { ReCreateHTTP(otherPort, nil) })
	retry.Stop()
	require.NoError(t, other.Close())
	time.Sleep(100 * time.Millisecond)
	require.False(t, reachable(), "stopped")
	_, err = net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(otherPort)), time.Second)
	require.Error(t, err)
}
