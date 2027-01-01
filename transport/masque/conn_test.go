package masque

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	connectip "github.com/metacubex/connect-ip-go"
	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// packet is an IPv4 packet with a number as its payload.
func packet(number int) []byte {
	b := make([]byte, 24)
	b[0], b[3], b[8], b[9] = 0x45, 24, 64, 17
	copy(b[12:], []byte{10, 0, 0, 1, 10, 0, 0, 2})
	binary.BigEndian.PutUint32(b[20:], uint32(number))
	return b
}

// startServer serves a tunnel with handle, and returns a connection to it.
func startServer(t *testing.T, handle func(*connectip.Conn)) *quic.Conn {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert, err := GenerateCert(key)
	require.NoError(t, err)
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http3.Server{
		EnableDatagrams: true,
		TLSConfig:       http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{{Certificate: cert, PrivateKey: key}}}),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := (&connectip.Proxy{}).Proxy(w, nil)
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = conn.AssignAddresses(ctx, []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")})
			_ = conn.AdvertiseRoute(ctx, []connectip.IPRoute{{StartIP: netip.MustParseAddr("0.0.0.0"), EndIP: netip.MustParseAddr("255.255.255.255")}})
			handle(conn)
		}),
	}
	go func() { _ = server.Serve(pc) }()
	t.Cleanup(func() { _ = server.Close(); _ = pc.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tlsConfig, err := PrepareTlsConfig(key, &key.PublicKey, ConnectSNI, false)
	require.NoError(t, err)
	quicConn, err := quic.DialAddr(ctx, pc.LocalAddr().String(), tlsConfig, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = quicConn.CloseWithError(0, "") })
	return quicConn
}

func connect(t *testing.T, quicConn *quic.Conn) *connectip.Conn {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, conn, err := ConnectTunnel(ctx, quicConn, ConnectURI)
	require.NoError(t, err)
	return conn
}

// http3 keeps 32 datagrams of a stream that nobody reads for a moment and drops the others.
func TestTunnelKeepsBurst(t *testing.T) {
	const count = 100
	quicConn := startServer(t, func(conn *connectip.Conn) {
		if _, err := conn.ReadPacket(); err != nil {
			return
		}
		for i := 0; i < count; i++ {
			_, _ = conn.WritePacket(packet(i))
		}
		_, _ = conn.ReadPacket()
	})
	conn := connect(t, quicConn)
	defer conn.Close()
	_, err := conn.WritePacket(packet(0))
	require.NoError(t, err)
	time.Sleep(300 * time.Millisecond)

	got := make(chan int, count)
	go func() {
		for i := 0; i < count; i++ {
			b, err := conn.ReadPacket()
			if err != nil {
				return
			}
			got <- int(binary.BigEndian.Uint32(b[20:]))
		}
	}()
	for i := 0; i < count; i++ {
		select {
		case number := <-got:
			require.Equal(t, i, number)
		case <-time.After(2 * time.Second):
			require.Fail(t, "a packet is missing", "%d of %d arrived", i, count)
		}
	}
}

// A reader must notice each end of a tunnel, or nothing would replace it.
func TestTunnelEnds(t *testing.T) {
	for name, end := range map[string]func(quicConn *quic.Conn, client, server *connectip.Conn){
		"client":     func(_ *quic.Conn, client, _ *connectip.Conn) { _ = client.Close() },
		"server":     func(_ *quic.Conn, _, server *connectip.Conn) { _ = server.Close() },
		"connection": func(quicConn *quic.Conn, _, _ *connectip.Conn) { _ = quicConn.CloseWithError(0, "") },
	} {
		t.Run(name, func(t *testing.T) {
			servers := make(chan *connectip.Conn, 1)
			ended := make(chan struct{})
			defer close(ended)
			quicConn := startServer(t, func(conn *connectip.Conn) { servers <- conn; <-ended })
			conn := connect(t, quicConn)
			result := make(chan error, 1)
			go func() {
				_, err := conn.ReadPacket()
				result <- err
			}()
			server := <-servers
			time.Sleep(50 * time.Millisecond)
			end(quicConn, conn, server)
			select {
			case err := <-result:
				require.True(t, errors.Is(err, net.ErrClosed), "%v", err)
			case <-time.After(3 * time.Second):
				require.Fail(t, "the reader still waits")
			}
		})
	}
}
