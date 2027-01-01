package xhttp

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"

	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// A server allows 100 streams on a connection unless it is told otherwise. A connection to it
// must not wait for others to end. With packet-up not even the first ones could upload then.
func TestH3ManyConnections(t *testing.T) {
	for _, mode := range []string{"stream-one", "stream-up", "packet-up"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			certificate, privateKey, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
			require.NoError(t, err)
			cert, err := tls.X509KeyPair([]byte(certificate), []byte(privateKey))
			require.NoError(t, err)
			cfg := Config{Path: "/x", Host: "example.com", Mode: mode}
			handler, err := NewServerHandler(ServerOption{Config: cfg, ConnHandler: func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}})
			require.NoError(t, err)
			udp, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer udp.Close()
			server := &http3.Server{Handler: handler, TLSConfig: http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}})}
			defer server.Close()
			go server.Serve(udp)

			cfg.ReuseConfig = &ReuseConfig{MaxConnections: "1"}
			client, err := NewClient(&cfg, func() http.RoundTripper {
				return NewTransport(nil, nil, func(ctx context.Context, quicCfg *quic.Config) (*quic.Conn, error) {
					return quic.DialAddrEarly(ctx, udp.LocalAddr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h3"}}, quicCfg)
				}, []string{"h3"}, 0, 0)
			}, nil, false)
			require.NoError(t, err)
			defer client.Close()

			var wg, ready sync.WaitGroup
			done := make(chan struct{})
			for i := 0; i < 130; i++ {
				wg.Add(1)
				ready.Add(1)
				go func() {
					defer wg.Done()
					defer ready.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					conn, err := client.Dial(ctx)
					if err != nil {
						t.Error(err)
						return
					}
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-done
						_ = conn.Close()
					}()
					_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
					if _, err = conn.Write([]byte("hello")); err != nil {
						t.Error(err)
						return
					}
					buf := make([]byte, 5)
					if _, err = io.ReadFull(conn, buf); err != nil {
						t.Error(err)
					}
				}()
			}
			ready.Wait()
			close(done)
			wg.Wait()
		})
	}
}
