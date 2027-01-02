package restls

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	stdtls "crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/sing/common"
	"github.com/stretchr/testify/require"
)

func unwrap(conn net.Conn) *serverConn {
	server, _ := common.Cast[*serverConn](conn)
	return server
}

// slowConn gets the data in small pieces.
type slowConn struct{ net.Conn }

func (c slowConn) Read(p []byte) (int, error) {
	if len(p) > 20 {
		p = p[:20]
	}
	time.Sleep(10 * time.Microsecond)
	return c.Conn.Read(p)
}

// connect returns both ends of a Restls connection.
func connect(t *testing.T, script string) (client, server net.Conn) {
	return connectWith(t, script, script, func(conn net.Conn) net.Conn { return conn })
}

func connectWith(t *testing.T, script, clientScript string, wrap func(net.Conn) net.Conn) (client, server net.Conn) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"example.com"}, NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	target, err := stdtls.Listen("tcp", "127.0.0.1:0", &stdtls.Config{
		Certificates:           []stdtls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		SessionTicketsDisabled: true, // they count as records of the script
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = target.Close() })
	go func() {
		conn, err := target.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(io.Discard, conn)
	}()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		defer close(accepted)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		server, err := Server(context.Background(), wrap(conn), &ServerConfig{ServerHostname: target.Addr().String(), Password: "password", RestlsScript: script})
		if err == nil {
			accepted <- server
		}
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	config, err := NewRestlsConfig("example.com", "password", "tls13", clientScript, "chrome")
	require.NoError(t, err)
	config.InsecureSkipVerify = true
	client, err = NewRestls(context.Background(), conn, config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	_, err = client.Write([]byte("hello")) // the server needs it to end the handshake
	require.NoError(t, err)
	server = <-accepted
	require.NotNil(t, server)
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

// Both the reader and the writer of a server may have to wait for the client. They must not
// do so for each other.
func TestServerScriptDoesNotDeadlock(t *testing.T) {
	const size = 100000
	client, server := connect(t, "100<1,100<1,100<1,100<1,100<1,100<1,100<1,100<1")
	require.NotNil(t, serverState(unwrap(server).Conn), "the library has changed")

	go func() { _, _ = io.Copy(io.Discard, server) }()
	go func() { _, _ = server.Write(make([]byte, size)) }()

	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err := io.ReadFull(client, make([]byte, size))
	require.NoError(t, err)
}

// The answer of the client can be here before the writer begins to wait for it.
func TestServerNoticesEarlyAnswer(t *testing.T) {
	const records = 3000
	client, server := connectWith(t, strings.Repeat("100<1,", records), "100", func(conn net.Conn) net.Conn { return conn })
	go func() { _, _ = io.Copy(io.Discard, server) }()
	go func() {
		for i := 0; i < records; i++ {
			_, _ = server.Write(make([]byte, 50))
		}
	}()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(15*time.Second)))
	_, err := io.ReadFull(client, make([]byte, records*50))
	require.NoError(t, err)
}

// The tunnel interrupts a read when it has reached the destination.
func TestServerReadDeadlineKeepsData(t *testing.T) {
	client, server := connectWith(t, "100", "100", func(conn net.Conn) net.Conn { return slowConn{conn} })
	_, err := io.ReadFull(server, make([]byte, 5))
	require.NoError(t, err)

	want := make([]byte, 0, 20000)
	go func() {
		for i := 0; i < 200; i++ {
			_, _ = client.Write(bytes.Repeat([]byte{byte(i)}, 100))
			time.Sleep(200 * time.Microsecond)
		}
	}()
	for i := 0; i < 200; i++ {
		want = append(want, bytes.Repeat([]byte{byte(i)}, 100)...)
	}
	var got []byte
	p := make([]byte, 1000)
	for start := time.Now(); len(got) < len(want) && time.Since(start) < 10*time.Second; {
		require.NoError(t, server.SetReadDeadline(time.Now().Add(100*time.Microsecond)))
		n, err := server.Read(p)
		got = append(got, p[:n]...)
		if err != nil {
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		}
	}
	require.True(t, bytes.Equal(want, got))
}

func TestServerStopsTimer(t *testing.T) {
	client, server := connect(t, "")
	_, err := io.ReadFull(server, make([]byte, 5))
	require.NoError(t, err)
	_ = client.Close()
	_ = server.Close()
	time.Sleep(50 * time.Millisecond) // it still reads what the client sent
	require.Nil(t, unwrap(server).raw.answering.timer)
}
