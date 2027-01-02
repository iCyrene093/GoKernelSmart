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

// The keepalives of the server don't tell whether anything gets there.
func TestSessionWatch(t *testing.T) {
	for _, noComp := range []bool{false, true} {
		config := Config{NoComp: noComp, KeepAlive: 1}
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		defer pc.Close()
		go NewServer(config).Serve(pc, func(conn net.Conn) {
			_, _ = io.Copy(conn, conn)
		})

		var read, written, closed atomic.Int64
		config.Watch = func(conn net.PacketConn) (net.PacketConn, SessionWatch) {
			return conn, SessionWatch{
				Read:    func() { read.Add(1) },
				Written: func() { written.Add(1) },
				Closed:  func() { closed.Add(1) },
			}
		}
		client := NewClient(config)
		defer client.Close()
		stream, err := client.OpenStream(context.Background(), func(context.Context) (net.PacketConn, net.Addr, error) {
			conn, err := net.ListenPacket("udp", "127.0.0.1:0")
			return conn, pc.LocalAddr(), err
		})
		require.NoError(t, err)
		b := []byte("x")
		_, err = stream.Write(b)
		require.NoError(t, err)
		_, err = io.ReadFull(stream, b)
		require.NoError(t, err)
		require.Positive(t, read.Load())
		require.Positive(t, written.Load())

		before := read.Load()
		time.Sleep(2500 * time.Millisecond)
		require.Equal(t, before, read.Load())
		_, err = stream.Write(b)
		require.NoError(t, err)
		_, err = io.ReadFull(stream, b)
		require.NoError(t, err)
		require.Greater(t, read.Load(), before)

		require.Zero(t, closed.Load())
		require.NoError(t, client.Close())
		require.Eventually(t, func() bool { return closed.Load() > 0 }, time.Second, 10*time.Millisecond)
	}
}
