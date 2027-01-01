package iface

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLastChange(t *testing.T) {
	NotifyChange()
	change := LastChange()
	require.Equal(t, change, LastNetworkChange())
	NotifyWake()
	wake := LastChange()
	require.True(t, wake.After(change))
	require.Equal(t, change, LastNetworkChange(), "the network may be the same")
	NotifyChange()
	require.True(t, LastChange().After(wake))
	require.Equal(t, LastChange(), LastNetworkChange())
}
