package provider

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProbesLimit(t *testing.T) {
	var running, most atomic.Int32
	count := func(wait time.Duration, result probeResult) func() probeResult {
		return func() probeResult {
			now := running.Add(1)
			defer running.Add(-1)
			for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
			}
			time.Sleep(wait)
			return result
		}
	}

	p := newProbes()
	for i := 0; i < 50; i++ {
		p.Go(count(time.Millisecond, probeAnswered))
	}
	p.Wait()
	require.Zero(t, running.Load())
	require.LessOrEqual(t, most.Load(), int32(minProbes))

	for i := 0; i < 50; i++ {
		p.Go(count(time.Millisecond, probeFailed))
	}
	p.Wait()
	require.LessOrEqual(t, most.Load(), int32(minProbes))
}

func TestProbesManyDead(t *testing.T) {
	const timeout = 50 * time.Millisecond
	p := newProbes()
	start := time.Now()
	for i := 0; i < 190; i++ {
		p.Go(func() probeResult {
			time.Sleep(timeout)
			return probeTimeout
		})
	}
	p.Wait()
	require.Less(t, time.Since(start), 12*timeout) // 19 with a fixed limit
	require.Equal(t, maxProbes, p.limit)

	p.Go(func() probeResult { return probeAnswered })
	p.Wait()
	require.Equal(t, minProbes, p.limit)
}
