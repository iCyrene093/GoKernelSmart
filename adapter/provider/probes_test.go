package provider

import (
	"sync"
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

	p = newProbes()
	for i := 0; i < 50; i++ {
		p.Go(count(time.Millisecond, probeFailed))
	}
	p.Wait()
	require.LessOrEqual(t, most.Load(), int32(minProbes))
}

func TestProbesManyDead(t *testing.T) {
	const timeout = 50 * time.Millisecond
	dead := func() probeResult {
		time.Sleep(timeout)
		return probeTimeout
	}
	p := newProbes()
	start := time.Now()
	for i := 0; i < 190; i++ {
		p.Go(dead)
	}
	require.Less(t, time.Since(start), 12*timeout) // 18 with a fixed limit
	require.LessOrEqual(t, moreProbes.Load(), int32(maxMoreProbes))

	// An answer may come with others still running.
	p.Go(func() probeResult {
		time.Sleep(2 * timeout)
		return probeAnswered
	})
	p.Wait()
	require.Zero(t, moreProbes.Load())
}

func TestProbesShareRoom(t *testing.T) {
	var wg sync.WaitGroup
	var running, most atomic.Int32
	for check := 0; check < 20; check++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := newProbes()
			for i := 0; i < 100; i++ {
				p.Go(func() probeResult {
					now := running.Add(1)
					defer running.Add(-1)
					for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
					}
					time.Sleep(10 * time.Millisecond)
					return probeTimeout
				})
			}
			p.Wait()
		}()
	}
	wg.Wait()
	require.LessOrEqual(t, most.Load(), int32(20*minProbes+maxMoreProbes))
	require.Zero(t, moreProbes.Load())
}
