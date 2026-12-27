package v5

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFragWriteNativeNoRoom(t *testing.T) {
	for _, size := range []int{-20, 0, 1} {
		err := fragWriteNative(nil, Packet{DATA: make([]byte, 1000)}, &bytes.Buffer{}, size)
		require.Error(t, err)
	}
}
