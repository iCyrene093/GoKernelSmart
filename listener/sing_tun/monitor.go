package sing_tun

import (
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"

	tun "github.com/metacubex/sing-tun"
	"github.com/metacubex/sing/common/x/list"
)

// updateInterval is a bit longer than the delay of tun.DefaultInterfaceMonitor.
const updateInterval = 1200 * time.Millisecond

// spacedMonitor is for tun.DefaultInterfaceMonitor, which looks for the default
// interface one second after an update and starts that second again with each other
// update. A new interface makes many of them, and the system reports them one per second
// on Linux, so nothing but the local network could be reached for as long, or for as
// long as the routes keep changing. With less frequent updates it looks in between.
type spacedMonitor struct {
	tun.NetworkUpdateMonitor
}

func (m spacedMonitor) RegisterCallback(callback tun.NetworkUpdateCallback) *list.Element[tun.NetworkUpdateCallback] {
	return m.NetworkUpdateMonitor.RegisterCallback(spaced(callback, updateInterval))
}

// spaced returns a function that calls f at once, or as soon as interval has passed since
// it was last called. Calls in the meantime count as one.
func spaced(f func(), interval time.Duration) func() {
	var (
		access  sync.Mutex
		last    time.Time
		pending bool
	)
	return func() {
		access.Lock()
		defer access.Unlock()
		if pending {
			return
		}
		if wait := interval - time.Since(last); !last.IsZero() && wait > 0 {
			pending = true
			time.AfterFunc(wait, func() {
				access.Lock()
				pending = false
				last = time.Now()
				access.Unlock()
				f()
			})
			return
		}
		last = time.Now()
		f()
	}
}

// later returns a function that has f called after delay. Calls until then count as one.
func later(f func(), delay time.Duration) func() {
	pending := atomic.NewBool(false)
	return func() {
		if pending.CompareAndSwap(false, true) {
			time.AfterFunc(delay, func() {
				pending.Store(false)
				f()
			})
		}
	}
}
