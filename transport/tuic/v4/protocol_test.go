package v4

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadAddressLongDomain(t *testing.T) {
	domain := strings.Repeat("a", 255)
	addr, err := ReadAddress(bytes.NewBuffer(append(append([]byte{AtypDomainName, 255}, domain...), 0, 80)))
	require.NoError(t, err)
	require.Equal(t, domain+":80", addr.String())

	_, err = ReadAddress(bytes.NewBuffer([]byte{AtypDomainName, 255}))
	require.Error(t, err)
}
