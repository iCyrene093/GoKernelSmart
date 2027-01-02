// Package ntp provide time.Now
//
// DON'T import other package in mihomo to keep minimal internal dependencies
package ntp

import (
	"sync"
	"sync/atomic"
	"time"
)

// The offset is only right for the clock that it was measured with. A device without a
// battery for its clock starts with a date of long ago, and a service of the system sets the
// clock at about the same time as this program measures the offset. To add the offset to a
// clock that is right made every certificate invalid until the next update of the offset.

const (
	stepTolerance = 2 * time.Second // reading both clocks isn't atomic
	nearlyRight   = time.Minute
)

type correction struct {
	offset time.Duration
	ahead  time.Duration // of the system clock when this was the offset
}

var (
	start   = time.Now()
	mu      sync.Mutex // for changes of current
	current atomic.Pointer[correction]
)

// Ahead is how much the system clock moved further than the time that passed for this
// process. It changes when the clock is set and when the system slept.
func Ahead() time.Duration {
	return aheadAt(time.Now())
}

func aheadAt(now time.Time) time.Duration {
	return now.Round(0).Sub(start.Round(0)) - now.Sub(start)
}

// Stepped tells whether the system clock was set, or the system slept, between two results
// of Ahead.
func Stepped(before, after time.Duration) bool {
	step := after - before
	return step < -stepTolerance || step > stepTolerance
}

// SetOffset sets what to add to the system clock. With 0 that is taken as it is.
func SetOffset(offset time.Duration) {
	setOffset(offset, Ahead())
}

func setOffset(offset, ahead time.Duration) {
	mu.Lock()
	defer mu.Unlock()
	if offset == 0 {
		current.Store(nil)
	} else {
		current.Store(&correction{offset: offset, ahead: ahead})
	}
}

func GetOffset() time.Duration {
	if current.Load() == nil {
		return 0
	}
	return offsetAt(Ahead())
}

func offsetAt(ahead time.Duration) time.Duration {
	c := current.Load()
	if c == nil {
		return 0
	}
	if !Stepped(c.ahead, ahead) {
		return c.offset
	}
	mu.Lock()
	defer mu.Unlock()
	if c = current.Load(); c == nil {
		return 0
	}
	if step := ahead - c.ahead; Stepped(c.ahead, ahead) {
		next := &correction{offset: c.offset, ahead: ahead}
		// Only sleep moves the clock forward without anyone setting it. Then the offset
		// is still right, but that it was needed before and isn't any more is no accident.
		if left := c.offset - step; step < 0 || -nearlyRight <= left && left <= nearlyRight {
			next.offset = left
		}
		current.Store(next)
		c = next
	}
	return c.offset
}

func Now() time.Time {
	now := time.Now()
	if current.Load() != nil {
		now = now.Add(offsetAt(aheadAt(now)))
	}
	return now
}
