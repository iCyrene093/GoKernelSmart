package executor

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/config"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

func TestRunLimited(t *testing.T) {
	ran := false
	<-runLimited(func(func()) { ran = true }, time.Minute)
	require.True(t, ran)

	release := make(chan struct{})
	start := time.Now()
	for _, done := range []chan struct{}{
		runLimited(func(func()) { <-release }, 20*time.Millisecond),
		runLimited(func(ready func()) { ready(); <-release }, time.Minute),
	} {
		require.Less(t, time.Since(start), 5*time.Second)
		select {
		case <-done:
			t.Fatal("must stay open while the function runs")
		default:
		}
		defer func(done chan struct{}) { <-done }(done)
	}
	close(release)
}

type testProvider struct {
	P.Provider
	vehicle P.VehicleType
	updated time.Time
}

func (p testProvider) VehicleType() P.VehicleType { return p.vehicle }
func (p testProvider) UpdatedAt() time.Time       { return p.updated }

func TestSplitLoaded(t *testing.T) {
	running := map[string]P.Provider{
		"loaded":  testProvider{vehicle: P.HTTP, updated: time.Now()},
		"missing": testProvider{vehicle: P.HTTP},
		"file":    testProvider{vehicle: P.File},
		"removed": testProvider{vehicle: P.HTTP},
	}
	config := map[string]P.Provider{}
	for _, name := range []string{"loaded", "missing", "file", "new"} {
		config[name] = testProvider{vehicle: P.HTTP}
	}
	loaded, missing := splitLoaded(config, running)
	require.ElementsMatch(t, []string{"loaded", "file", "new"}, lo.Keys(loaded))
	require.ElementsMatch(t, []string{"missing"}, lo.Keys(missing))
	loaded, missing = splitLoaded(config, nil)
	require.Len(t, loaded, 4)
	require.Empty(t, missing)
}

func TestParseKeepsRoutingMark(t *testing.T) {
	old := dialer.DefaultRoutingMark.Load()
	defer dialer.DefaultRoutingMark.Store(old)

	// a mark that TUN set
	dialer.DefaultRoutingMark.Store(0x2024)
	rollback := temporaryUpdateGeneral(&config.General{})
	require.EqualValues(t, 0x2024, dialer.DefaultRoutingMark.Load())
	rollback()
	require.EqualValues(t, 0x2024, dialer.DefaultRoutingMark.Load())

	// the one of the new config is for its downloads
	rollback = temporaryUpdateGeneral(&config.General{RoutingMark: 1})
	require.EqualValues(t, 1, dialer.DefaultRoutingMark.Load())
	rollback()
	require.EqualValues(t, 0x2024, dialer.DefaultRoutingMark.Load())
}
