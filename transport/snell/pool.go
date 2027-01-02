package snell

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/pool"
	"github.com/metacubex/mihomo/transport/shadowsocks/shadowaead"
)

// staleTimeout is how long the answer on a connection from the pool may take before the
// others in it are dropped too.
const staleTimeout = 3 * time.Second

// closeTimeout is how long the end of a request may take to be written.
const closeTimeout = 5 * time.Second

type Pool struct {
	pool *pool.Pool[*Snell]

	mu      sync.Mutex
	waiting time.Time // since when no connection from the pool got an answer
}

// dropStale is called before a connection is taken. When the path of the idle connections
// died, one request after another would fail to find that out, and new connections work.
func (p *Pool) dropStale() {
	p.mu.Lock()
	stale := !p.waiting.IsZero() && time.Since(p.waiting) >= staleTimeout
	if stale {
		p.waiting = time.Time{}
	}
	p.mu.Unlock()
	if stale {
		p.pool.Clear()
	}
}

func (p *Pool) wait() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiting.IsZero() {
		p.waiting = time.Now()
	}
}

func (p *Pool) answered() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.waiting = time.Time{}
}

const (
	poolConnNew int32 = iota
	poolConnReusable
	poolConnClosed
)

func (p *Pool) Get() (net.Conn, error) {
	return p.GetContext(context.Background())
}

func (p *Pool) GetContext(ctx context.Context) (net.Conn, error) {
	p.dropStale()
	elm, err := p.pool.GetContext(ctx)
	if err != nil {
		return nil, err
	}

	conn := &PoolConn{Snell: elm, pool: p}
	if elm.pooled {
		conn.unanswered.Store(true)
		p.wait()
		if elm.Transport != nil {
			conn.answer.Watch(func() uint64 { return 0 }, func(d time.Duration, _ bool) bool {
				return N.Unacknowledged(elm.Transport) >= d
			}, func() { _ = elm.Transport.Close() })
		}
	}
	return conn, nil
}

func (p *Pool) Put(conn *Snell) {
	if err := HalfClose(conn); err != nil {
		_ = conn.Close()
		return
	}

	p.put(conn)
}

func (p *Pool) put(conn *Snell) {
	conn.pooled = true
	p.pool.Put(conn)
}

func (p *Pool) Close() error {
	p.pool.Close()
	return nil
}

type PoolConn struct {
	*Snell
	pool               *Pool
	closeWriteOnce     sync.Once
	closeWriteReusable bool
	closeWriteErr      error
	closeOnce          sync.Once
	closeErr           error
	reusableState      atomic.Int32
	peerClosed         atomic.Bool
	unanswered         atomic.Bool // only for one that was in the pool
	answer             N.AnswerWait
}

func (pc *PoolConn) Read(b []byte) (int, error) {
	n, err := pc.Snell.Read(b)
	if (n > 0 || err == shadowaead.ErrZeroChunk) && pc.unanswered.CompareAndSwap(true, false) {
		pc.answer.Done()
		pc.pool.answered()
	}
	if err == shadowaead.ErrZeroChunk {
		pc.peerClosed.Store(true)
		return n, io.EOF
	}
	return n, err
}

func (pc *PoolConn) Write(b []byte) (int, error) {
	return pc.Snell.Write(b)
}

// MarkReusable allows Close to return this request to the pool after the request header is committed.
func (pc *PoolConn) MarkReusable() {
	pc.reusableState.CompareAndSwap(poolConnNew, poolConnReusable)
}

func (pc *PoolConn) CloseWrite() error {
	_, err := pc.closeWrite()
	return err
}

func (pc *PoolConn) closeWrite() (bool, error) {
	pc.closeWriteOnce.Do(func() {
		if pc.reusableState.Swap(poolConnClosed) != poolConnReusable {
			pc.closeWriteErr = pc.Snell.Close()
			return
		}
		pc.closeWriteReusable = true
		pc.closeWriteErr = writeZeroChunk(pc.Snell)
	})
	return pc.closeWriteReusable, pc.closeWriteErr
}

func (pc *PoolConn) Close() error {
	pc.closeOnce.Do(func() {
		pc.answer.Done()
		// On a dead path the zero chunk would wait behind what couldn't be sent before.
		_ = pc.Snell.SetWriteDeadline(time.Now().Add(closeTimeout))
		reusable, err := pc.closeWrite()
		if err != nil {
			pc.closeErr = err
			_ = pc.Snell.Close()
			return
		}
		if !reusable {
			return
		}

		if !pc.peerClosed.Load() {
			_ = pc.Snell.Close()
			return
		}
		// mihomo use SetReadDeadline to break bidirectional copy between client and server.
		// reset it before reuse connection to avoid io timeout error.
		_ = pc.Snell.Conn.SetDeadline(time.Time{})
		pc.Snell.reply = false
		pc.pool.put(pc.Snell)
	})
	return pc.closeErr
}

func NewPool(factory func(context.Context) (*Snell, error)) *Pool {
	p := pool.New[*Snell](
		func(ctx context.Context) (*Snell, error) {
			return factory(ctx)
		},
		pool.WithAge[*Snell](15000),
		pool.WithSize[*Snell](10),
		pool.WithEvict[*Snell](func(item *Snell) {
			_ = item.Close()
		}),
	)

	return &Pool{pool: p}
}
