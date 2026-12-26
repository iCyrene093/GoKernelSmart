package iface

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveInterfaceAppearedLater(t *testing.T) {
	ifaces, err := net.Interfaces()
	require.NoError(t, err)
	if len(ifaces) == 0 {
		t.Skip("no interface")
	}
	FlushCache()
	lastMiss.Store(0)
	t.Cleanup(FlushCache)
	_, _, _ = caches.Do(func() (*ifaceCache, error) { return &ifaceCache{}, nil }) // filled before it was there

	iface, err := ResolveInterface(ifaces[0].Name)
	require.NoError(t, err)
	require.Equal(t, ifaces[0].Index, iface.Index)

	_, err = ResolveInterface("does-not-exist")
	require.ErrorIs(t, err, ErrIfaceNotFound)
}
