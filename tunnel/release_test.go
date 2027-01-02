package tunnel

import (
	"io"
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

// stuckConn can't end a Read, like an HTTP/2 stream on a connection whose path is dead.
type stuckConn struct{ N.ExtendedConn }

func (c stuckConn) Read(b []byte) (int, error) {
	n, err := c.ExtendedConn.Read(b)
	if err != nil {
		select {}
	}
	return n, err
}

func (stuckConn) Close() error { return nil }

func TestAbortDoesNotWaitForRead(t *testing.T) {
	inbound, client := net.Pipe()
	defer client.Close()
	local, server := net.Pipe()
	defer server.Close()
	tracker := statistic.NewTCPTracker(testConn{ExtendedConn: N.NewExtendedConn(stuckConn{N.NewExtendedConn(local)})}, statistic.DefaultManager, &C.Metadata{}, nil, 0, 0, false)
	go handleSocket(inbound, tracker)
	_ = tracker.Close() // the timeout of Close is running already
	require.NoError(t, tracker.Abort())
	require.NoError(t, client.SetReadDeadline(time.Now().Add(releaseTimeout/4)))
	_, err := client.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}
