package ca

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplaceCertificates(t *testing.T) {
	certificate, _, _, err := NewRandomTLSKeyPair(KeyPairTypeP256)
	require.NoError(t, err)
	before := GetCertPool()

	var invalid []string
	restore := ReplaceCertificates([]string{"", certificate, "no certificate"}, func(certificate string, err error) {
		assert.Error(t, err)
		invalid = append(invalid, certificate)
	})
	assert.Equal(t, []string{"", "no certificate"}, invalid)
	during := GetCertPool()
	assert.False(t, before.Equal(during))
	tlsConfig, err := GetTLSConfig(Option{})
	require.NoError(t, err)
	assert.Same(t, during, tlsConfig.RootCAs)

	// the connections that verify with the former pool meanwhile must not see it change
	nested := ReplaceCertificates(nil, nil)
	assert.True(t, before.Equal(GetCertPool()))
	nested()
	assert.Same(t, during, GetCertPool())

	restore()
	assert.Same(t, before, GetCertPool())
}
