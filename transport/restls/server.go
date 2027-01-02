package restls

import (
	"context"
	"net"
	"reflect"
	"sync"
	"time"
	"unsafe"

	N "github.com/metacubex/mihomo/common/net"

	tls "github.com/metacubex/restls-client-go"
)

const (
	// answerTimeout is how long it may take to answer a record of the client.
	answerTimeout = 5 * time.Millisecond
	// waitTimeout is how long a writer waits at most after the last record of the client.
	waitTimeout = time.Second
)

// noteClientRecord lets a writer go on that waits for a record of the client.
//
//go:linkname noteClientRecord github.com/metacubex/restls-client-go.(*restlsServerState).noteClientRecord
func noteClientRecord(state unsafe.Pointer)

// Server accepts a client. Its script can make a writer wait for a record of the client, and
// the writer keeps the lock for writes meanwhile. The reader needs that lock too when such a
// record asks for an answer, and then it reads no further ones: if it had taken a record
// just before the writer began to wait, both of them would wait forever. The writer goes on
// without the record then, which the client doesn't mind.
//
// The writer also begins to wait only after it has sent its record. The answer of the client
// may have come by then, and there is no other one.
//
// A read deadline that ends a read in the middle of a record would lose the part that was
// read already, and the connection with it. The tunnel does so to most connections while
// it dials, so the result can't be a serverConn itself.
func Server(ctx context.Context, conn net.Conn, config *ServerConfig) (net.Conn, error) {
	raw := &serverRawConn{Conn: conn}
	inbound := net.Conn(raw)
	if _, ok := conn.(closeWriter); ok {
		inbound = serverRawCloseWriter{raw}
	}
	server, err := tls.RestlsServer(ctx, inbound, config)
	if err != nil {
		return nil, err
	}
	if state := serverState(server); state != nil {
		raw.answering.start(func() { noteClientRecord(state) })
	}
	return N.NewDeadlineConn(&serverConn{Conn: server, raw: raw}), nil
}

func serverState(server net.Conn) unsafe.Pointer {
	v := reflect.Indirect(reflect.ValueOf(server))
	if v.Kind() != reflect.Struct {
		return nil
	}
	if state := v.FieldByName("state"); state.Kind() == reflect.Pointer {
		return state.UnsafePointer()
	}
	return nil
}

// answering calls a function again and again while the reader is busy with a record. It also
// does so once after a record of the client that came after the last one to the client, and
// once more later on. The last one to the client can be from the target, and then there is
// no way to tell if the client has answered the one before.
type answering struct {
	mu       sync.Mutex
	timer    *time.Timer // nil before start and after stop
	busy     bool
	answered bool
	waited   bool // the next call is the last one
}

func (a *answering) start(release func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.busy = false // that was the handshake
	a.timer = time.AfterFunc(answerTimeout, func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.timer == nil {
			return
		}
		if a.busy || a.answered || a.waited {
			release()
		}
		if a.busy {
			a.timer.Reset(answerTimeout)
		} else if !a.waited {
			a.waited = true
			a.timer.Reset(waitTimeout)
		}
	})
}

func (a *answering) stop() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
}

func (a *answering) set(busy bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.busy = busy
	if busy && a.timer != nil {
		a.waited = false
		a.timer.Reset(answerTimeout)
	}
}

func (a *answering) received() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answered = true
}

func (a *answering) writing() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.busy { // else it may be what the client has asked for
		a.answered = false
	}
}

type closeWriter interface{ CloseWrite() error }

// serverRawConn notes when a record arrives.
type serverRawConn struct {
	net.Conn
	answering answering
}

func (c *serverRawConn) Read(p []byte) (int, error) {
	c.answering.set(false)
	n, err := c.Conn.Read(p)
	if err == nil {
		c.answering.received()
		c.answering.set(true)
	}
	return n, err
}

func (c *serverRawConn) Write(p []byte) (int, error) {
	c.answering.writing()
	return c.Conn.Write(p)
}

type serverRawCloseWriter struct{ *serverRawConn }

func (c serverRawCloseWriter) CloseWrite() error { return c.Conn.(closeWriter).CloseWrite() }

type serverConn struct {
	net.Conn
	raw *serverRawConn
}

func (c *serverConn) Read(p []byte) (int, error) {
	c.raw.answering.set(true) // the first record has come with the handshake
	n, err := c.Conn.Read(p)
	c.raw.answering.set(false)
	return n, err
}

func (c *serverConn) Close() error {
	c.raw.answering.stop()
	return c.Conn.Close()
}
