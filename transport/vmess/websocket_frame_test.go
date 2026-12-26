package vmess

import (
	"bytes"
	"io"
	"net"
	"testing"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

type writeRecorder struct {
	net.Conn
	writes [][]byte
}

func (c *writeRecorder) Write(b []byte) (int, error) {
	c.writes = append(c.writes, append([]byte(nil), b...))
	return len(b), nil
}

// A pong is written while reading, so a frame in two writes can be torn by it.
func TestWebsocketWriteIsOneFrame(t *testing.T) {
	for _, state := range []ws.State{ws.StateClientSide, ws.StateServerSide} {
		for _, size := range []int{0, 1, 125, 126, 65535, 65536, 200000} {
			payload := bytes.Repeat([]byte{0xa5, 0x5a, 0x11}, size/3+1)[:size]
			original := append([]byte(nil), payload...)
			rec := &writeRecorder{}
			n, err := newWebsocketConn(rec, state).Write(payload)
			require.NoError(t, err)
			require.Equal(t, size, n)
			require.True(t, bytes.Equal(original, payload), "the caller's data must stay untouched")
			require.Len(t, rec.writes, 1)

			r := bytes.NewReader(rec.writes[0])
			frame, err := ws.ReadFrame(r)
			require.NoError(t, err)
			_, err = r.ReadByte()
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, ws.OpBinary, frame.Header.OpCode)
			require.Equal(t, state.ClientSide(), frame.Header.Masked)
			if frame.Header.Masked {
				frame = ws.UnmaskFrame(frame)
			}
			require.True(t, bytes.Equal(original, frame.Payload))
		}
	}
}
