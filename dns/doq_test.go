package dns

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/tls"
	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

// startDoQServer answers all queries except those for silent names. With keepOpen it
// only ends the stream after the answer when the client tells that it is done.
func startDoQServer(t *testing.T, maxStreams int64, keepOpen bool) (client *dnsOverQUIC, conns *atomic.Int32, silent chan struct{}) {
	t.Helper()
	certificate, privateKey, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	require.NoError(t, err)
	keyPair, err := tls.X509KeyPair([]byte(certificate), []byte(privateKey))
	require.NoError(t, err)
	packetConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	listener, err := quic.Listen(packetConn, &tls.Config{
		Certificates: []tls.Certificate{keyPair},
		NextProtos:   []string{NextProtoDQ},
	}, &quic.Config{MaxIncomingStreams: maxStreams})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = listener.Close()
		_ = packetConn.Close()
	})

	conns, silent = &atomic.Int32{}, make(chan struct{}, 1)
	serve := func(stream *quic.Stream) {
		query, err := io.ReadAll(stream)
		msg := new(D.Msg)
		if err != nil || len(query) < 2 || msg.Unpack(query[2:]) != nil {
			return
		}
		if msg.Question[0].Name == "silent.test." {
			silent <- struct{}{}
			return
		}
		reply, err := new(D.Msg).SetReply(msg).Pack()
		if err != nil {
			return
		}
		_, _ = stream.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(reply))), reply...))
		if keepOpen {
			<-stream.Context().Done() // the client wants no more
		}
		_ = stream.Close()
	}
	go func() {
		for {
			conn, err := listener.Accept(context.Background())
			if err != nil {
				return
			}
			conns.Add(1)
			go func() {
				for {
					stream, err := conn.AcceptStream(context.Background())
					if err != nil {
						return
					}
					go serve(stream)
				}
			}()
		}
	}()

	client = newDoQ(packetConn.LocalAddr().String(), nil, map[string]string{"skip-cert-verify": "true"}, nil, "")
	t.Cleanup(func() { _ = client.Close() })
	return client, conns, silent
}

func exchangeDoQ(ctx context.Context, client *dnsOverQUIC, name string) error {
	_, err := client.ExchangeContext(ctx, new(D.Msg).SetQuestion(name, D.TypeA))
	return err
}

// Others may wait for their answers on the same connection.
func TestDoQCanceledQueryKeepsConnection(t *testing.T) {
	client, conns, silent := startDoQServer(t, 100, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, exchangeDoQ(ctx, client, "a.test."))

	canceled, cancelQuery := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() { result <- exchangeDoQ(canceled, client, "silent.test.") }()
	<-silent
	cancelQuery()
	require.ErrorIs(t, <-result, context.Canceled)

	require.NoError(t, exchangeDoQ(ctx, client, "b.test."))
	require.EqualValues(t, 1, conns.Load())
}

// A server may keep streams open after the answer, and allows only so many of them.
func TestDoQReleasesStreams(t *testing.T) {
	client, conns, _ := startDoQServer(t, 1, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 5; i++ {
		require.NoError(t, exchangeDoQ(ctx, client, "a.test."), "query %d", i)
	}
	require.EqualValues(t, 1, conns.Load())
}
