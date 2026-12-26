package strmatcher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The domains come from clients and may hold any byte.
func TestMphMatcherAnyByte(t *testing.T) {
	g := NewMphMatcherGroup()
	for pattern, matcherType := range map[string]Type{"google": Substr, "例子": Substr, "example.com": Domain} {
		_, err := g.AddPattern(pattern, matcherType)
		require.NoError(t, err)
	}
	g.Build()

	for i := 0; i < 256; i++ {
		c := string([]byte{byte(i)})
		require.NotPanics(t, func() {
			require.Empty(t, g.Match("goo"+c+"gle.test"), "%q", c)
			require.NotEmpty(t, g.Match(c+"google"+c), "%q", c)
		})
	}
	require.NotEmpty(t, g.Match("www.例子.test"))
	require.NotEmpty(t, g.Match("www.example.com"))
	require.Empty(t, g.Match("www.example.org"))
	require.Empty(t, g.Match(""))
}
