// Package clock measures time for expiry in the memory of this process.
//
// The wall clock can be set back, typically by NTP some time after boot when the
// hardware clock was hours ahead. Whatever expires by it would then last that much
// longer. The monotonic clock isn't set, but it stands still while the system
// sleeps. This clock advances with either of them and never goes back.
package clock

import (
	"sync"
	"sync/atomic"
	"time"
)

// Reading both clocks isn't atomic, and NTP adjusts the wall clock in small steps.
const tolerance = int64(time.Second)

type clock struct {
	start time.Time

	mu     sync.Mutex
	base   atomic.Int64 // the wall clock relative to the monotonic one
	offset atomic.Int64 // sum of the time the wall clock was set back
}

func (c *clock) observe(ahead int64) (offset int64) {
	diff := ahead - c.base.Load()
	if -tolerance <= diff && diff <= tolerance {
		return c.offset.Load()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	diff = ahead - c.base.Load()
	if diff < -tolerance {
		c.offset.Add(-diff)
	}
	if diff < -tolerance || diff > tolerance {
		c.base.Store(ahead)
	}
	return c.offset.Load()
}

func (c *clock) offsetAt(now time.Time) time.Duration {
	return time.Duration(c.observe(int64(now.Round(0).Sub(c.start.Round(0)) - now.Sub(c.start))))
}

var process = &clock{start: time.Now()}

// Offset is what has to be added to the wall clock to get the time of this clock.
func Offset() time.Duration {
	return process.offsetAt(time.Now())
}

// Now has no monotonic reading, so it can be stored as a number and compared.
// It equals the wall clock unless that was set back since the start.
func Now() time.Time {
	now := time.Now()
	return now.Round(0).Add(process.offsetAt(now))
}
