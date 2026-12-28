package shadowquic

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/jls-quic-go"
	"github.com/metacubex/jls-tls"
	"github.com/stretchr/testify/require"
)

func TestAssociationCloseInterruptsWrite(t *testing.T) {
	cert, key, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	require.NoError(t, err)
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	require.NoError(t, err)
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{pair}, NextProtos: []string{"test"},
	}, &quic.Config{
		EnableDatagrams: true, MaxIncomingUniStreams: 1,
		InitialStreamReceiveWindow: 1024, MaxStreamReceiveWindow: 1024,
	})
	require.NoError(t, err)
	defer listener.Close()
	for _, name := range []string{"stream limit", "flow control"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, err := quic.DialAddr(ctx, listener.Addr().String(), &tls.Config{
				InsecureSkipVerify: true, NextProtos: []string{"test"},
			}, &quic.Config{EnableDatagrams: true})
			require.NoError(t, err)
			defer conn.CloseWithError(0, "")
			peer, err := listener.Accept(ctx)
			require.NoError(t, err)
			state := newConnState(conn)
			control, err := conn.OpenStreamSync(ctx)
			require.NoError(t, err)
			a := newAssociation(state, control, udpModeStream)
			dst := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9001}
			_, err = a.WriteTo([]byte("hello"), dst)
			require.NoError(t, err)
			_, err = peer.AcceptUniStream(ctx)
			require.NoError(t, err)
			remote, err := peer.AcceptStream(ctx)
			require.NoError(t, err)
			deadline, _ := ctx.Deadline()
			require.NoError(t, remote.SetReadDeadline(deadline))
			_, _, err = ReadUDPControl(remote)
			require.NoError(t, err)

			// A second destination needs a new stream. On the existing
			// stream, the peer never reads past its first receive window.
			if name == "stream limit" {
				dst.Port++
			}
			writeDone := make(chan error, 1)
			go func() {
				_, err := a.WriteTo(make([]byte, 32768), dst)
				writeDone <- err
			}()
			if name == "stream limit" {
				_, _, err = ReadUDPControl(remote)
				require.NoError(t, err)
			} else {
				require.Eventually(t, func() bool { return a.writing.Load() != nil }, time.Second, time.Millisecond)
			}
			select {
			case err := <-writeDone:
				t.Fatalf("expected blocked write, got %v", err)
			default:
			}
			closed := make(chan struct{})
			go func() { _ = a.Close(); close(closed) }()
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("association close blocked")
			}
			select {
			case err := <-writeDone:
				require.Error(t, err)
			case <-ctx.Done():
				t.Fatal("write still blocked")
			}
			_, err = a.WriteTo(nil, dst)
			require.ErrorIs(t, err, net.ErrClosed)
			state.mu.Lock()
			remaining := len(state.activeSend)
			state.mu.Unlock()
			require.Zero(t, remaining)

			// A sibling association can still use this QUIC connection.
			other, err := conn.OpenStreamSync(ctx)
			require.NoError(t, err)
			b := newAssociation(state, other, udpModeDatagram)
			defer b.Close()
			_, err = b.WriteTo([]byte("ok"), dst)
			require.NoError(t, err)
			data, err := peer.ReceiveDatagram(ctx)
			require.NoError(t, err)
			_, payload, err := DecodeDatagram(data)
			require.NoError(t, err)
			require.Equal(t, []byte("ok"), payload)
		})
	}
}
