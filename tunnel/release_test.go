package tunnel

import (
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/require"
)

type testConn struct {
	N.ExtendedConn
	C.Connection
}

func (testConn) Chains() C.Chain           { return nil }
func (testConn) ProviderChains() C.Chain   { return nil }
func (testConn) RemoteDestination() string { return "" }

func TestRelayEndsWithoutReader(t *testing.T) {
	old := releaseTimeout
	releaseTimeout = 200 * time.Millisecond
	defer func() { releaseTimeout = old }()

	inbound, client := net.Pipe() // the client never reads, like one that canceled a download
	defer client.Close()
	local, server := net.Pipe()
	defer server.Close()
	tracker := statistic.NewTCPTracker(testConn{ExtendedConn: N.NewExtendedConn(local)}, statistic.DefaultManager, &C.Metadata{}, nil, 0, 0, false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handleSocket(inbound, tracker)
	}()
	_, err := server.Write([]byte("data")) // read by the relay, which can't pass it on
	require.NoError(t, err)

	select {
	case <-done:
		t.Fatal("ended although the outbound is open")
	case <-time.After(2 * releaseTimeout):
	}
	require.NoError(t, tracker.Close())
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the relay goes on forever")
	}
}

func TestRelayKeepsWhatArrived(t *testing.T) {
	inbound, client := net.Pipe()
	local, server := net.Pipe()
	tracker := statistic.NewTCPTracker(testConn{ExtendedConn: N.NewExtendedConn(local)}, statistic.DefaultManager, &C.Metadata{}, nil, 0, 0, false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handleSocket(inbound, tracker)
	}()
	_, err := server.Write([]byte("data"))
	require.NoError(t, err)
	_ = server.Close()
	require.NoError(t, tracker.Close())
	time.Sleep(100 * time.Millisecond) // a slow client
	b := make([]byte, 4)
	_, err = client.Read(b)
	require.NoError(t, err)
	require.Equal(t, "data", string(b))
	<-done
}
