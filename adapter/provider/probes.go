package provider

import (
	"sync"

	"github.com/metacubex/mihomo/common/atomic"
)

const (
	minProbes = 10
	// maxMoreProbes is for all running checks together, every group can have its own.
	maxMoreProbes = 70
)

var moreProbes atomic.Int32

type probeResult int

const (
	probeFailed probeResult = iota
	probeAnswered
	probeTimeout
)

// probes limits how many proxies a health check tests at once. Dead ones hold
// their place for the whole timeout, and with a fixed limit a check of a list
// with many of them takes minutes to get to the one that works. So each timeout
// makes room for one more, and an answer takes the additional room back.
type probes struct {
	mu      sync.Mutex
	free    sync.Cond
	running int
	more    int32 // part of moreProbes
}

func newProbes() *probes {
	p := &probes{}
	p.free.L = &p.mu
	return p
}

// Go runs fn in a goroutine as soon as there is room for it.
func (p *probes) Go(fn func() probeResult) {
	p.mu.Lock()
	for p.running >= minProbes+int(p.more) {
		p.free.Wait()
	}
	p.running++
	p.mu.Unlock()

	go func() {
		result := probeFailed
		defer func() { p.done(result) }()
		result = fn()
	}()
}

func (p *probes) done(result probeResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.running--
	switch result {
	case probeAnswered:
		p.release()
	case probeTimeout:
		if moreProbes.Add(1) <= maxMoreProbes {
			p.more++
		} else {
			moreProbes.Add(-1)
		}
	}
	p.free.Broadcast()
}

func (p *probes) release() {
	moreProbes.Add(-p.more)
	p.more = 0
}

// Wait returns when everything passed to Go has ended. There must be no Go after it.
func (p *probes) Wait() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.running > 0 {
		p.free.Wait()
	}
	p.release()
}
