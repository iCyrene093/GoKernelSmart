package provider

import "sync"

const (
	minProbes = 10
	maxProbes = 80
)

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
	limit   int
}

func newProbes() *probes {
	p := &probes{limit: minProbes}
	p.free.L = &p.mu
	return p
}

// Go runs fn in a goroutine as soon as there is room for it.
func (p *probes) Go(fn func() probeResult) {
	p.mu.Lock()
	for p.running >= p.limit {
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
		p.limit = minProbes
	case probeTimeout:
		if p.limit < maxProbes {
			p.limit++
		}
	}
	p.free.Broadcast()
}

// Wait returns when everything passed to Go has ended.
func (p *probes) Wait() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.running > 0 {
		p.free.Wait()
	}
}
