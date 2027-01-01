package restls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	stdtls "crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// connect returns both ends of a Restls connection.
func connect(t *testing.T, script string) (client, server net.Conn) {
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
		server, err := Server(context.Background(), conn, &ServerConfig{ServerHostname: target.Addr().String(), Password: "password", RestlsScript: script})
		if err == nil {
			accepted <- server
		}
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	config, err := NewRestlsConfig("example.com", "password", "tls13", script, "chrome")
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
	require.NotNil(t, serverState(server.(*serverConn).Conn), "the library has changed")

	go func() { _, _ = io.Copy(io.Discard, server) }()
	go func() { _, _ = server.Write(make([]byte, size)) }()

	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err := io.ReadFull(client, make([]byte, size))
	require.NoError(t, err)
}

func TestServerStopsTimer(t *testing.T) {
	client, server := connect(t, "")
	_, err := io.ReadFull(server, make([]byte, 5))
	require.NoError(t, err)
	_ = client.Close()
	_ = server.Close()
	time.Sleep(50 * time.Millisecond) // it still reads what the client sent
	require.Nil(t, server.(*serverConn).raw.answering.timer)
}
