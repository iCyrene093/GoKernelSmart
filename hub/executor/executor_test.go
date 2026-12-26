package executor

import (
	"testing"
	"time"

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
