package restls

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/net/deadline"

	tls "github.com/metacubex/restls-client-go"
	"github.com/stretchr/testify/require"
)

// A script that waits for the server holds back what is written. That must not take up all
// the memory if the server never answers.
func TestWriteWaitsForHeldBack(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	raw := &rawConn{Conn: local, written: make(chan struct{}, 1)}
	conn := &Restls{
		UConn:         tls.UClient(raw, &tls.Config{ServerName: "example.com"}, tls.HelloChrome_Auto),
		raw:           raw,
		writeDeadline: deadline.MakePipeDeadline(),
		closed:        make(chan struct{}),
	}
	write := func() chan error {
		done := make(chan error, 1)
		go func() {
			_, err := conn.Write(make([]byte, 1000))
			done <- err
		}()
		return done
	}
	raw.heldBack.Store(maxHeldBack)

	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(50*time.Millisecond)))
	require.ErrorIs(t, <-write(), os.ErrDeadlineExceeded)
	require.NoError(t, conn.SetWriteDeadline(time.Time{}))

	done := write()
	select {
	case err := <-done:
		require.Fail(t, "did not wait", err)
	case <-time.After(50 * time.Millisecond):
	}
	go io.ReadFull(remote, make([]byte, 1))
	_, err := raw.Write([]byte("x")) // the server answered
	require.NoError(t, err)
	hello := make([]byte, 1)
	_, err = io.ReadFull(remote, hello) // not connected yet, so that's what comes first
	require.NoError(t, err)
	require.EqualValues(t, 22, hello[0])

	raw.heldBack.Store(maxHeldBack)
	blocked := write()
	time.Sleep(10 * time.Millisecond)
	_ = conn.Close()
	require.True(t, errors.Is(<-blocked, net.ErrClosed))
	require.Error(t, <-done)
}
