package outboundgroup

import (
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/require"
)

type testedProvider struct {
	P.ProxyProvider
	url    string
	tested []string
}

func (p *testedProvider) VehicleType() P.VehicleType { return P.File }
func (p *testedProvider) HealthCheckURL() string     { return p.url }

func (p *testedProvider) RegisterHealthCheckTask(url string, _ utils.IntRanges[uint16], _ string, _ uint) {
	p.tested = append(p.tested, url)
}

func TestProvidersTestURLOfGroup(t *testing.T) {
	const urlA, urlB = "https://a.example", "https://b.example"
	for _, test := range []struct {
		group, url    string
		providers     []string
		tested, other []string
	}{
		{"fallback", "", []string{"", ""}, []string{C.DefaultTestURL}, []string{C.DefaultTestURL}},
		{"url-test", "", []string{"", urlB}, []string{urlB}, []string{urlB}},
		{"load-balance", urlA, []string{"", urlB}, []string{urlA}, []string{urlA}},
		{"select", "", []string{"", urlB}, nil, nil},
		{"select", urlA, []string{"", urlB}, []string{urlA}, []string{urlA}},
	} {
		a, b := &testedProvider{url: test.providers[0]}, &testedProvider{url: test.providers[1]}
		config := map[string]any{"name": "group", "type": test.group, "url": test.url, "use": []any{"a", "b"}}
		_, err := ParseProxyGroup(config, map[string]C.Proxy{"COMPATIBLE": compatibleProxy{}}, map[string]P.ProxyProvider{"a": a, "b": b}, nil, nil)
		require.NoError(t, err)
		require.Equal(t, test.tested, a.tested, "%s %s", test.group, test.url)
		require.Equal(t, test.other, b.tested, "%s %s", test.group, test.url)
	}
}

type compatibleProxy struct{ C.Proxy }

func (compatibleProxy) Adapter() C.ProxyAdapter { return nil }
