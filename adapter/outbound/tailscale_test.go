//go:build with_gvisor && !no_tailscale

package outbound

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestTailscaleStartIsRetried(t *testing.T) {
	home := C.Path.HomeDir()
	dir := t.TempDir()
	C.SetHomeDir(dir)
	t.Cleanup(func() { C.SetHomeDir(home) })

	// a file where the state directory belongs lets the first start fail
	stateDir := filepath.Join(dir, "state")
	require.NoError(t, os.WriteFile(stateDir, nil, 0o600))
	ts, err := NewTailscale(TailscaleOption{Name: "ts", StateDir: "state", ControlURL: "http://127.0.0.1:1"})
	require.NoError(t, err)
	defer func() { require.NoError(t, ts.Close()) }()
	require.Error(t, ts.start())

	require.NoError(t, os.Remove(stateDir))
	require.Error(t, ts.start()) // too early for another attempt
	ts.startMux.Lock()
	ts.startErrTime = time.Now().Add(-tailscaleStartRetryInterval)
	ts.startMux.Unlock()
	require.NoError(t, ts.start())
	require.NoError(t, ts.start())
}
