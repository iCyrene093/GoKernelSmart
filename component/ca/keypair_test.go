package ca

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestKeyPairIsReloaded(t *testing.T) {
	home := C.Path.HomeDir()
	dir := t.TempDir()
	C.SetHomeDir(dir)
	defer C.SetHomeDir(home)
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	write := func() {
		cert, key, _, err := NewRandomTLSKeyPair(KeyPairTypeP256)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(certPath, []byte(cert), 0o600))
		require.NoError(t, os.WriteFile(keyPath, []byte(key), 0o600))
	}
	write()
	load, err := NewTLSKeyPairLoader(certPath, keyPath)
	require.NoError(t, err)
	before, err := load()
	require.NoError(t, err)
	old := before.Certificate[0]
	write()
	require.Eventually(t, func() bool {
		after, err := load()
		return err == nil && string(after.Certificate[0]) != string(old)
	}, 90*time.Second, 50*time.Millisecond)
	require.Equal(t, old, before.Certificate[0], "a handshake in progress keeps its certificate")
}
