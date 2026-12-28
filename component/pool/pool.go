package pool

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/component/iface"
)

type Factory[T any] func(context.Context) (T, error)

type entry[T any] struct {
	elm  T
	time time.Time
}

type Option[T any] func(*pool[T])

// WithEvict set the evict callback
func WithEvict[T any](cb func(T)) Option[T] {
	return func(p *pool[T]) {
		p.evict = cb
	}
}

// WithAge defined element max age (millisecond)
func WithAge[T any](maxAge int64) Option[T] {
	return func(p *pool[T]) {
		p.maxAge = maxAge
	}
}

// WithSize defined max size of Pool
func WithSize[T any](maxSize int) Option[T] {
	return func(p *pool[T]) {
		p.ch = make(chan *entry[T], maxSize)
	}
}

// Pool is for GC, see New for detail
type Pool[T any] struct {
	*pool[T]
}

type pool[T any] struct {
	ch      chan *entry[T]
	factory Factory[T]
	evict   func(T)
	maxAge  int64
	closed  atomic.Bool
}

func (p *pool[T]) GetContext(ctx context.Context) (T, error) {
	now := time.Now()
	for {
		select {
		case item := <-p.ch:
			elm := item
			if p.maxAge != 0 && now.Sub(item.time).Milliseconds() > p.maxAge {
				if p.evict != nil {
					p.evict(elm.elm)
				}
				continue
			}
			if item.time.Before(iface.LastChange()) {
				// a connection may be bound to an interface that isn't connected anymore
				if p.evict != nil {
					p.evict(elm.elm)
				}
				continue
			}

			return elm.elm, nil
		default:
			return p.factory(ctx)
		}
	}
}

func (p *pool[T]) Get() (T, error) {
	return p.GetContext(context.Background())
}

func (p *pool[T]) Put(item T) {
	e := &entry[T]{
		elm:  item,
		time: time.Now(),
	}

	select {
	case p.ch <- e:
		if p.closed.Load() { // the drain of Close may have missed it
			p.drain()
		}
		return
	default:
		// pool is full
		if p.evict != nil {
			p.evict(item)
		}
		return
	}
}

func (p *pool[T]) drain() {
	for {
		select {
		case item := <-p.ch:
			if p.evict != nil {
				p.evict(item.elm)
			}
		default:
			// Never wait for more: this may run as a finalizer, and all finalizers
			// of the process share one goroutine.
			return
		}
	}
}

// Clear evicts the elements of the pool.
func (p *Pool[T]) Clear() { p.drain() }

// Close evicts the elements of the pool, and all that are put into it later. An owner
// that is reachable from the factory has to call it: it makes the pool part of a
// cycle, so that the finalizer never runs.
func (p *Pool[T]) Close() {
	p.closed.Store(true)
	p.drain()
}

func New[T any](factory Factory[T], options ...Option[T]) *Pool[T] {
	p := &pool[T]{
		ch:      make(chan *entry[T], 10),
		factory: factory,
	}

	for _, option := range options {
		option(p)
	}

	P := &Pool[T]{p}
	runtime.SetFinalizer(P, (*Pool[T]).Close)
	return P
}
