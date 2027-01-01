package executor

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/config"

	"github.com/stretchr/testify/require"
)

func TestRunLimited(t *testing.T) {
	ran := false
	<-runLimited(func() { ran = true }, time.Minute)
	require.True(t, ran)

	release := make(chan struct{})
	start := time.Now()
	done := runLimited(func() { <-release }, 20*time.Millisecond)
	require.Less(t, time.Since(start), 5*time.Second)
	select {
	case <-done:
		t.Fatal("must stay open while the function runs")
	default:
	}
	close(release)
	<-done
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
