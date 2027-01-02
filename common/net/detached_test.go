package net

import (
	"net"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDetached(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	detached, known := Detached(pc)
	require.False(t, detached)
	require.Equal(t, runtime.GOOS == "linux" || runtime.GOOS == "android", known)
	_ = pc.Close()
	_, known = Detached(pc)
	require.False(t, known)

	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_, known = Detached(a)
	require.False(t, known)
}
