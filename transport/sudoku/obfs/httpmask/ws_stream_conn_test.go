package httpmask

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

type wsWriteRecorder struct {
	net.Conn
	writes [][]byte
}

func (c *wsWriteRecorder) Write(b []byte) (int, error) {
	c.writes = append(c.writes, append([]byte(nil), b...))
	return len(b), nil
}

// A frame in two writes can be torn by the pong that reading writes.
func TestWSStreamWriteIsOneFrame(t *testing.T) {
	for _, state := range []ws.State{ws.StateClientSide, ws.StateServerSide} {
		payload := bytes.Repeat([]byte{1, 2, 3, 4, 5}, 5000)
		original := append([]byte(nil), payload...)
		rec := &wsWriteRecorder{}
		n, err := newWSStreamConn(rec, state).Write(payload)
		require.NoError(t, err)
		require.Equal(t, len(payload), n)
		require.True(t, bytes.Equal(original, payload), "the caller's data must stay untouched")
		require.Len(t, rec.writes, 1)
		frame, err := ws.ReadFrame(bytes.NewReader(rec.writes[0]))
		require.NoError(t, err)
		require.Equal(t, state.ClientSide(), frame.Header.Masked)
		if frame.Header.Masked {
			frame = ws.UnmaskFrame(frame)
		}
		require.True(t, bytes.Equal(original, frame.Payload))
	}
}

// Either side can end its data and still read what the other one sends.
func TestWSStreamHalfClose(t *testing.T) {
	a, b := net.Pipe()
	client, server := newWSStreamConn(a, ws.StateClientSide), newWSStreamConn(b, ws.StateServerSide)
	defer client.Close()
	defer server.Close()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	_ = server.SetDeadline(time.Now().Add(5 * time.Second))

	go func() {
		_, _ = client.Write([]byte("request"))
		_ = client.(interface{ CloseWrite() error }).CloseWrite()
	}()
	data, err := io.ReadAll(server)
	require.NoError(t, err)
	require.Equal(t, "request", string(data))
	go func() {
		_, _ = server.Write([]byte("answer"))
		_ = server.(interface{ CloseWrite() error }).CloseWrite()
	}()
	data, err = io.ReadAll(client)
	require.NoError(t, err)
	require.Equal(t, "answer", string(data))
	_, err = client.Write([]byte("x"))
	require.ErrorIs(t, err, net.ErrClosed)
}
