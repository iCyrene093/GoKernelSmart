package kcptun

import (
	"net"

	"github.com/metacubex/kcp-go"
)

// sessionConn is a KCP session for smux.
//
// Once its socket failed to send, a KCP session refuses all further writes, but it still
// reads. Smux would go on with streams that can only receive, and most of them wait for an
// answer to something that was never sent. Closing the session ends them instead.
type sessionConn struct {
	*kcp.UDPSession
	watch SessionWatch
}

func (c *sessionConn) Write(b []byte) (int, error) {
	n, err := c.UDPSession.Write(b)
	c.written(err)
	return n, err
}

func (c *sessionConn) WriteBuffers(v [][]byte) (int, error) {
	n, err := c.UDPSession.WriteBuffers(v)
	c.written(err)
	return n, err
}

func (c *sessionConn) written(err error) {
	if err != nil { // smux sets no deadlines
		_ = c.Close()
	} else if c.watch.Written != nil {
		c.watch.Written()
	}
}

func (c *sessionConn) Close() error {
	if c.watch.Closed != nil {
		c.watch.Closed()
	}
	return c.UDPSession.Close()
}

const (
	smuxHeaderSize = 8
	smuxCommandNOP = 3
)

// smuxConn finds out when smux reads something else than a keepalive. The peer sends those
// even if nothing gets there anymore.
type smuxConn struct {
	net.Conn
	read func()
}

func newSmuxConn(conn net.Conn, read func()) net.Conn {
	c := &smuxConn{Conn: conn, read: read}
	if session, ok := conn.(*sessionConn); ok {
		return struct {
			*smuxConn
			buffersWriter
		}{c, session}
	}
	return c
}

// buffersWriter is what smux looks for.
type buffersWriter interface {
	WriteBuffers(v [][]byte) (int, error)
}

func (c *smuxConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 && !(n == smuxHeaderSize && len(b) == smuxHeaderSize && b[1] == smuxCommandNOP) {
		c.read()
	}
	return n, err
}
