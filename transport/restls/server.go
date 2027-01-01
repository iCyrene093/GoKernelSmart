package restls

import (
	"context"
	"net"
	"reflect"
	"sync"
	"time"
	"unsafe"

	tls "github.com/metacubex/restls-client-go"
)

// answerTimeout is how long it may take to answer a record of the client.
const answerTimeout = 5 * time.Millisecond

// noteClientRecord lets a writer go on that waits for a record of the client.
//
//go:linkname noteClientRecord github.com/metacubex/restls-client-go.(*restlsServerState).noteClientRecord
func noteClientRecord(state unsafe.Pointer)

// Server accepts a client. Its script can make a writer wait for a record of the client, and
// the writer keeps the lock for writes meanwhile. The reader needs that lock too when such a
// record asks for an answer, and then it reads no further ones: if it had taken a record
// just before the writer began to wait, both of them would wait forever. The writer goes on
// without the record then, which the client doesn't mind.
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
	return &serverConn{Conn: server, raw: raw}, nil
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

// answering calls a function again and again while the reader is busy with a record.
type answering struct {
	mu    sync.Mutex
	timer *time.Timer // nil before start and after stop
	busy  bool
}

func (a *answering) start(release func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.busy = false // that was the handshake
	a.timer = time.AfterFunc(answerTimeout, func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.busy && a.timer != nil {
			release()
			a.timer.Reset(answerTimeout)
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
	if a.timer == nil {
		return
	}
	if busy {
		a.timer.Reset(answerTimeout)
	} else {
		a.timer.Stop()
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
	c.answering.set(err == nil)
	return n, err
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
