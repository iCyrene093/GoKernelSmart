package proxydialer

import (
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	jlsquic "github.com/metacubex/jls-quic-go"
	"github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

type fakePacketConn struct {
	C.PacketConn
	write  func(p []byte) error
	put    int
	closed chan struct{}
}

func (c *fakePacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	return 0, nil, io.ErrShortBuffer
}

func (c *fakePacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	return []byte("payload"), func() { c.put++ }, &net.UDPAddr{Port: 1}, nil
}

func (c *fakePacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	return len(p), c.write(p)
}

func (c *fakePacketConn) Close() error {
	close(c.closed)
	return nil
}

func TestPacketConnBehavesLikeSocket(t *testing.T) {
	writeErrs := make(chan error, 1)
	fake := &fakePacketConn{write: func([]byte) error { return <-writeErrs }, closed: make(chan struct{})}
	pc := NewPacketConn(fake)

	p := make([]byte, 3)
	n, _, err := pc.ReadFrom(p)
	require.NoError(t, err)
	require.Equal(t, "pay", string(p[:n]))
	require.Equal(t, 1, fake.put)

	for _, tooLarge := range []error{&quic.DatagramTooLargeError{}, fmt.Errorf("wrapped: %w", &jlsquic.DatagramTooLargeError{})} {
		n, err = pc.WriteTo(p, nil)
		require.NoError(t, err)
		require.Equal(t, 3, n)
		writeErrs <- tooLarge
	}
	_, err = pc.WriteTo(p, nil)
	require.NoError(t, err)
	writeErrs <- io.ErrClosedPipe
	require.Eventually(t, func() bool { return pc.(*packetConn).err.Load() != nil }, time.Second, time.Millisecond)
	_, err = pc.WriteTo(p, nil)
	require.ErrorIs(t, err, io.ErrClosedPipe, "the error of the last packet")

	require.NoError(t, pc.Close())
	_, err = pc.WriteTo(p, nil)
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestPacketConnFlushesOnClose(t *testing.T) {
	var written atomic.Int32
	fake := &fakePacketConn{write: func(p []byte) error {
		time.Sleep(time.Millisecond)
		written.Add(int32(p[0]))
		return nil
	}, closed: make(chan struct{})}
	pc := NewPacketConn(fake)
	p := make([]byte, 1)
	for i := 1; i <= 10; i++ {
		p[0] = byte(i)
		_, err := pc.WriteTo(p, nil)
		require.NoError(t, err)
	}
	require.NoError(t, pc.Close())
	<-fake.closed
	require.EqualValues(t, 55, written.Load())
}

// A proxy whose path is dead takes no more packets for as long as its connection lasts.
func TestPacketConnWithStuckProxy(t *testing.T) {
	var written atomic.Int32
	resume := make(chan struct{})
	fake := &fakePacketConn{write: func([]byte) error { <-resume; written.Add(1); return nil }, closed: make(chan struct{})}
	pc := NewPacketConn(fake)
	start := time.Now()
	for i := 0; i < 100; i++ {
		_, err := pc.WriteTo(make([]byte, 1000), nil)
		require.NoError(t, err)
	}
	require.Less(t, time.Since(start), 2*packetWriteTimeout)
	close(resume)
	require.Eventually(t, func() bool { return !pc.(*packetConn).stalled.Load() && len(pc.(*packetConn).queue) == 0 }, time.Second, time.Millisecond)
	before := written.Load()
	_, err := pc.WriteTo([]byte{1}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return written.Load() > before }, time.Second, time.Millisecond, "works again")
	require.NoError(t, pc.Close())
	<-fake.closed

	stuck := make(chan struct{})
	defer close(stuck)
	fake = &fakePacketConn{write: func([]byte) error { <-stuck; return nil }, closed: make(chan struct{})}
	pc = NewPacketConn(fake)
	_, err = pc.WriteTo([]byte{1}, nil)
	require.NoError(t, err)
	start = time.Now()
	require.NoError(t, pc.Close())
	require.Less(t, time.Since(start), packetWriteTimeout/2)
	<-fake.closed
	require.Less(t, time.Since(start), 2*packetWriteTimeout)
}
