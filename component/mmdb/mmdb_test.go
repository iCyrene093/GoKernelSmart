package mmdb

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestLookupCodeWithoutDatabase(t *testing.T) {
	home := C.Path.HomeDir()
	defer C.SetHomeDir(home)
	C.SetHomeDir(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(C.Path.HomeDir(), "geoip.metadb"), []byte("broken"), 0o600))

	ip := net.IPv4(192, 0, 2, 1)
	require.Empty(t, LookupCode(ip)) // used to end the process
	retry := ipRetry.Load()
	require.NotZero(t, retry)
	require.Empty(t, LookupCode(ip))
	require.Equal(t, retry, ipRetry.Load(), "must not open the file for every connection")

	ipRetry.Store(time.Now().Add(-time.Second).UnixNano())
	require.Empty(t, LookupCode(ip))
	require.Greater(t, ipRetry.Load(), time.Now().UnixNano(), "tried again")
}
