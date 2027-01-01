package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

const (
	// lastResortMaxFailures is how many dials in a row may fail before another member is tried.
	lastResortMaxFailures = 3
	// lastResortAvoid is for how long the members that failed them come after all others.
	lastResortAvoid = time.Minute
)

// lastResort chooses the member to use while none passes the health check. The test URL may
// be what doesn't work, or the network was down during the last check. A fixed member could
// be one that never works, as subscriptions often start with such, and nothing would change
// until a check succeeds. So the dials decide: it is the member of the last one that worked,
// until several in a row fail.
//
// Those may also have failed because of their destination. So the member that worked last
// gets its turn again after each of the others.
//
// A member like DIRECT is only chosen if it is the first. It works for most destinations,
// but that isn't what the group is for.
type lastResort struct {
	mu       sync.Mutex
	worked   string // the member of the last dial that did
	used     string // the chosen member
	given    string // the one given up just before
	failures int    // of used in a row
	failed   map[string]time.Time
}

func (r *lastResort) choose(proxies []C.Proxy, now time.Time) C.Proxy {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, at := range r.failed {
		if now.Sub(at) >= lastResortAvoid {
			delete(r.failed, name)
		}
	}
	var worked, other C.Proxy
	for i, proxy := range proxies {
		if i != 0 && !isRemote(proxy) {
			continue
		}
		switch name := proxy.Name(); name {
		case r.used:
			return proxy
		case r.given:
		case r.worked:
			worked = proxy
		default:
			if other == nil || r.failed[name].Before(r.failed[other.Name()]) {
				other = proxy
			}
		}
	}
	chosen := proxies[0]
	if worked != nil {
		chosen = worked
	} else if other != nil {
		chosen = other
	}
	r.used, r.failures = chosen.Name(), 0
	return chosen
}

func isRemote(proxy C.Proxy) bool {
	switch proxy.Type() {
	case C.Direct, C.Compatible, C.Reject, C.RejectDrop, C.Pass, C.Dns:
		return false
	}
	return true
}

func (r *lastResort) dialWorked(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.worked, r.given, r.failures = name, "", 0
	if r.used != name { // members pass the health check again
		r.used = ""
	}
}

func (r *lastResort) dialFailed(name string, err error, now time.Time) {
	if errors.Is(err, context.Canceled) || errors.Is(err, C.ErrNotSupport) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if name != r.used {
		return
	}
	if r.failures++; r.failures >= lastResortMaxFailures {
		if r.failed == nil {
			r.failed = map[string]time.Time{}
		}
		r.failed[name] = now
		r.used, r.given = "", name
	}
}
