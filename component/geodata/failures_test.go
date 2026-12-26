package geodata

import (
	"os"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/geodata/router"

	"github.com/stretchr/testify/require"
)

type countingLoader struct {
	LoaderImplementation
	loads *int
}

func (l countingLoader) LoadSiteByPath(string, string) ([]*router.Domain, error) {
	*l.loads++
	return nil, os.ErrNotExist
}

func (l countingLoader) LoadIPByPath(string, string) ([]*router.CIDR, error) {
	*l.loads++
	return nil, os.ErrNotExist
}

// A missing entry is asked for by every connection and must not be searched each time.
func TestFailedLoadIsRemembered(t *testing.T) {
	var loads int
	RegisterGeoDataLoaderImplementationCreator("counting", func() LoaderImplementation {
		return countingLoader{loads: &loads}
	})
	old := geoLoaderName
	SetLoader("counting")
	defer func() {
		SetLoader(old)
		delete(loaders, "counting")
		ClearGeoSiteCache()
		ClearGeoIPCache()
	}()

	for name, test := range map[string]struct {
		load     func() error
		clear    func()
		failures *loadFailures
	}{
		"geosite": {func() error { _, err := LoadGeoSiteMatcher("missing"); return err }, ClearGeoSiteCache, &geoSiteFailures},
		"geoip":   {func() error { _, err := LoadGeoIPMatcher("missing"); return err }, ClearGeoIPCache, &geoIPFailures},
	} {
		t.Run(name, func(t *testing.T) {
			loads = 0
			for i := 0; i < 5; i++ {
				require.Error(t, test.load())
			}
			require.Equal(t, 1, loads)

			test.clear() // the database was updated
			require.Error(t, test.load())
			require.Equal(t, 2, loads)

			failure := test.failures.failed["missing"]
			failure.until = time.Now().Add(-time.Second)
			test.failures.failed["missing"] = failure
			require.Error(t, test.load())
			require.Equal(t, 3, loads)
		})
	}
}
