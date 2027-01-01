package outbound

import (
	"context"
	"encoding/pem"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A handshake may take longer than a request waits, but not when the server is silent.
func TestOpenVPNHandshakeTime(t *testing.T) {
	const silence = 300 * time.Millisecond
	newAdapter := func(t *testing.T, answer bool) *OpenVPN {
		server, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		t.Cleanup(func() { _ = server.Close() })
		go func() {
			buf := make([]byte, 2000)
			for {
				_, addr, err := server.ReadFromUDP(buf)
				if err != nil {
					return
				}
				for answer { // something that isn't a complete handshake
					if _, err = server.WriteToUDP([]byte{8 << 3, 1}, addr); err != nil {
						return
					}
					time.Sleep(silence / 5)
				}
			}
		}()
		ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("x")})
		o, err := NewOpenVPN(OpenVPNOption{
			Name: "ovpn", Server: "127.0.0.1", Port: server.LocalAddr().(*net.UDPAddr).Port, Proto: "udp",
			CA: string(ca), Username: "u", Password: "p",
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = o.Close() })
		return o
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*silence)
	defer cancel()
	start := time.Now()
	_, _, err := newAdapter(t, false).startLocked(ctx, silence)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Less(t, time.Since(start), 3*silence)

	_, _, err = newAdapter(t, true).startLocked(ctx, silence)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// The request that began the handshake doesn't end it.
	o := newAdapter(t, true)
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(silence, cancel)
	_, _, err = o.run(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, o.runLock.TryAcquire(1))
	require.NoError(t, o.Close())
}
