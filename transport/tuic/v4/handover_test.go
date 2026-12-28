package v4

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/tuic/types"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

func loopbackPair(t *testing.T) (*quic.Conn, *quic.Conn) {
	t.Helper()
	dial := loopbackDialer(t)
	first, _ := dial()
	second, _ := dial()
	return first, second
}

func loopbackDialer(t *testing.T) func() (*quic.Conn, *quic.Conn) {
	t.Helper()
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	require.NoError(t, err)
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	require.NoError(t, err)
	conf := &quic.Config{EnableDatagrams: true}
	l, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"test"}}, conf)
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	return func() (*quic.Conn, *quic.Conn) {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		c, err := quic.DialAddr(ctx, l.Addr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"test"}}, conf)
		require.NoError(t, err)
		peer, err := l.Accept(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { c.CloseWithError(0, "") })
		return c, peer
	}
}

func handoverClient(conn *quic.Conn) *clientImpl {
	return &clientImpl{
		ClientOption: &ClientOption{MaxOpenStreams: 1, UdpRelayMode: types.NATIVE, MaxUdpRelayPacketSize: 1200},
		udp:          true,
		quicConn:     conn,
	}
}

func TestHandoverOldFailure(t *testing.T) {
	old, current := loopbackPair(t)
	c := handoverClient(old)
	oldPC, err := c.ListenPacket(context.Background(), nil)
	require.NoError(t, err)
	c.forceClose(old, net.ErrClosed)
	c.quicConn = current
	pc, err := c.ListenPacket(context.Background(), nil)
	require.NoError(t, err)
	defer pc.Close()
	_, err = c.ListenPacket(context.Background(), nil)
	require.ErrorIs(t, err, types.TooManyOpenStreams)
	require.Equal(t, 1, c.udpInputMap.Size())
	c.deferQuicConn(old, &net.OpError{Op: "read", Net: "udp", Err: net.ErrClosed})
	_ = oldPC.Close()
	c.releaseStream(old) // simulate delayed cleanup after the stream timeout
	require.EqualValues(t, 1, c.OpenStreams())
	require.Same(t, current, c.quicConn)
	require.NoError(t, current.Context().Err())
	require.Equal(t, 1, c.udpInputMap.Size(), "late old error removed current UDP session")
}

func TestHandoverCloseWrite(t *testing.T) {
	_, current := loopbackPair(t)
	c := handoverClient(current)
	pc, err := c.ListenPacket(context.Background(), nil)
	require.NoError(t, err)
	start := make(chan struct{})
	done := make(chan struct{})
	go func() {
		<-start
		pc.WriteTo([]byte("hello"), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234})
		close(done)
	}()
	read := make(chan error, 1)
	go func() {
		<-start
		_, _, err := pc.ReadFrom(make([]byte, 32))
		read <- err
	}()
	close(start)
	_ = pc.Close()
	<-done
	select {
	case err := <-read:
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("close did not unblock the reader")
	}
	_, err = pc.WriteTo([]byte("hello"), nil)
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestDialResponseContext(t *testing.T) {
	for _, name := range []string{"cancel", "connected", "fast-open"} {
		t.Run(name, func(t *testing.T) {
			conn, peer := loopbackDialer(t)()
			client := handoverClient(conn)
			client.udp = false
			client.FastOpen = name == "fast-open"
			client.RequestTimeout = 10 * time.Second
			testCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(testCtx)
			defer cancel()
			var stream net.Conn
			var dialErr error
			done := make(chan struct{})
			go func() {
				stream, dialErr = client.DialContext(ctx, &C.Metadata{Host: "test.example", DstPort: 443, NetWork: C.TCP})
				close(done)
			}()
			server, err := peer.AcceptStream(testCtx)
			require.NoError(t, err)
			reply := func() {
				var b bytes.Buffer
				require.NoError(t, NewResponseSucceed().WriteTo(&b))
				b.WriteString("ok")
				_, err := server.Write(b.Bytes())
				require.NoError(t, err)
			}
			switch name {
			case "cancel":
				cancel()
			case "connected":
				reply()
			}
			select {
			case <-done:
			case <-testCtx.Done():
				t.Fatal("dial did not finish")
			}
			require.NoError(t, conn.Context().Err())
			if name == "cancel" {
				require.ErrorIs(t, dialErr, context.Canceled)
				require.Nil(t, stream)
				return
			}
			require.NoError(t, dialErr)
			defer stream.Close()
			cancel()
			if client.FastOpen {
				reply()
			}
			require.NoError(t, stream.SetReadDeadline(time.Now().Add(time.Second)))
			buf := make([]byte, 2)
			_, err = io.ReadFull(stream, buf)
			require.NoError(t, err)
			require.Equal(t, "ok", string(buf))
		})
	}
}
