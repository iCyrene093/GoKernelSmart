package listener

import (
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/log"
)

// listenRetryDelays are the waits before listeners that failed to start are tried again,
// the last one repeats. The address may only appear later, at boot for example, which ends the
// wait, or the port may still be in use. Nobody could connect until the next reload otherwise.
var listenRetryDelays = []time.Duration{5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute}

var listenFailures atomic.Int64

func listenError(format string, v ...any) {
	listenFailures.Add(1)
	log.Errorln(format, v...)
}

// Retry starts a group of listeners, and again those that failed.
type Retry struct {
	mu         sync.Mutex
	generation int
}

// Run replaces what was run before. create must skip the listeners that run already.
func (r *Retry) Run(create func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.generation++
	r.run(create, r.generation, 0)
}

// Stop ends the attempts, none is running when it returns.
func (r *Retry) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.generation++
}

func (r *Retry) run(create func(), generation, attempt int) {
	failures := listenFailures.Load()
	create()
	if listenFailures.Load() == failures {
		return
	}
	if attempt >= len(listenRetryDelays) {
		attempt = len(listenRetryDelays) - 1
	}
	delay := listenRetryDelays[attempt]
	log.Warnln("Will try to start the failed listeners again in %s", delay)
	iface.AfterChange(delay, func(changed bool) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.generation != generation {
			return
		}
		if changed { // a new IPv6 address can't be used at once
			attempt = -1
		}
		r.run(create, generation, attempt+1)
	})
}

// The groups that a config sets.
var (
	PortRetry    Retry
	InboundRetry Retry
	TunnelRetry  Retry
)
