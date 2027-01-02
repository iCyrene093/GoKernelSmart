//go:build linux && !android

package sing_tun

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeviceStateMissing(t *testing.T) {
	good := deviceState{exists: true, up: true, address: true, routes: true}
	require.Empty(t, good.missing(good))
	require.Contains(t, deviceState{}.missing(good), "removed")
	require.Contains(t, deviceState{exists: true, address: true}.missing(good), "down")
	require.Contains(t, deviceState{exists: true, up: true, routes: true}.missing(good), "address")
	require.Contains(t, deviceState{exists: true, up: true, address: true}.missing(good), "routes")

	// without auto-route, or the permission to set the device up
	manual := deviceState{exists: true}
	require.Empty(t, good.missing(manual))
	require.Empty(t, manual.missing(manual))
	require.Contains(t, deviceState{}.missing(manual), "removed")
}
