package kcptun

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type brokenPacketConn struct {
	net.PacketConn
	broken atomic.Bool
}

func (c *brokenPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.broken.Load() {
		return 0, syscall.ENETUNREACH
	}
	return c.PacketConn.WriteTo(b, addr)
}

// Streams must not wait for an answer on a session that can't send anymore.
func TestBrokenSocketEndsStreams(t *testing.T) {
	for _, noComp := range []bool{false, true} {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		defer pc.Close()
		go NewServer(Config{NoComp: noComp}).Serve(pc, func(conn net.Conn) {
			_, _ = io.Copy(conn, conn)
		})

		var ours *brokenPacketConn
		client := NewClient(Config{NoComp: noComp})
		defer client.Close()
		dial := func(context.Context) (net.PacketConn, net.Addr, error) {
			conn, err := net.ListenPacket("udp", "127.0.0.1:0")
			ours = &brokenPacketConn{PacketConn: conn}
			return ours, pc.LocalAddr(), err
		}
		stream, err := client.OpenStream(context.Background(), dial)
		require.NoError(t, err)
		b := []byte("x")
		_, err = stream.Write(b)
		require.NoError(t, err)
		_, err = io.ReadFull(stream, b)
		require.NoError(t, err)

		ours.broken.Store(true)
		ended := make(chan struct{})
		go func() {
			_, _ = stream.Read(b)
			close(ended)
		}()
		for i := 0; i < 3; i++ { // the first is taken before the session knows
			_, _ = stream.Write(b)
			time.Sleep(50 * time.Millisecond)
		}
		select {
		case <-ended:
		case <-time.After(3 * time.Second):
			t.Fatal("the stream still waits")
		}

		stream, err = client.OpenStream(context.Background(), dial)
		require.NoError(t, err)
		_, err = stream.Write(b)
		require.NoError(t, err)
		_, err = io.ReadFull(stream, b)
		require.NoError(t, err, "a new session works")
	}
}
