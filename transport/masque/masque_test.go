package masque

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

func TestClientCertificateIsFresh(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverCert, err := GenerateCert(serverKey)
	require.NoError(t, err)
	config, err := PrepareTlsConfig(key, &serverKey.PublicKey, ConnectSNI, false)
	require.NoError(t, err)

	handshake := func() *x509.Certificate {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		clientConfig := config.Clone()
		clientConfig.NextProtos = nil
		result := make(chan error, 1)
		go func() { result <- tls.Client(client, clientConfig).Handshake() }()
		tlsServer := tls.Server(server, &tls.Config{
			Certificates: []tls.Certificate{{Certificate: serverCert, PrivateKey: serverKey}},
			ClientAuth:   tls.RequireAnyClientCert,
		})
		require.NoError(t, tlsServer.Handshake())
		require.NoError(t, <-result)
		return tlsServer.ConnectionState().PeerCertificates[0]
	}
	first := handshake()
	require.True(t, key.PublicKey.Equal(first.PublicKey))
	time.Sleep(1100 * time.Millisecond) // the precision of a certificate is a second
	require.True(t, handshake().NotAfter.After(first.NotAfter), "must be made for each handshake")
}
