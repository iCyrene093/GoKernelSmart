package contextutils

import (
	"context"
	"errors"
	"sync"
	"time"
)

type patientCtx struct {
	context.Context
	done chan struct{}
	once sync.Once
	err  error
}

func (c *patientCtx) Done() <-chan struct{} { return c.done }

func (c *patientCtx) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

func (c *patientCtx) end(err error) {
	c.once.Do(func() {
		c.err = err
		close(c.done)
	})
}

// WithPatience returns a copy of parent that takes its cancellation as a timeout when it
// comes after patience or later. A HTTP client, for one, cancels the dial of its connection
// when the deadline of the request passes. What it dials with could otherwise not tell this
// from a request that isn't needed anymore, which says nothing about the path.
func WithPatience(parent context.Context, patience time.Duration) (context.Context, context.CancelFunc) {
	c := &patientCtx{Context: parent, done: make(chan struct{})}
	start := time.Now()
	stop := AfterFunc(parent, func() {
		err := parent.Err()
		if errors.Is(err, context.Canceled) && time.Since(start) >= patience {
			err = context.DeadlineExceeded
		}
		c.end(err)
	})
	return c, func() {
		stop()
		c.end(context.Canceled)
	}
}
