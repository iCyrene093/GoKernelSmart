package kcptun

import "github.com/metacubex/kcp-go"

// sessionConn is a KCP session for smux.
//
// Once its socket failed to send, a KCP session refuses all further writes, but it still
// reads. Smux would go on with streams that can only receive, and most of them wait for an
// answer to something that was never sent. Closing the session ends them instead.
//
// It keeps the WriteBuffers of the session, which smux looks for.
type sessionConn struct {
	*kcp.UDPSession
	onRead func() // optional, called for each read that returned data
}

func (c *sessionConn) Read(b []byte) (int, error) {
	n, err := c.UDPSession.Read(b)
	if n > 0 && c.onRead != nil {
		c.onRead()
	}
	return n, err
}

func (c *sessionConn) Write(b []byte) (int, error) {
	n, err := c.UDPSession.Write(b)
	if err != nil { // smux sets no deadlines
		_ = c.UDPSession.Close()
	}
	return n, err
}

func (c *sessionConn) WriteBuffers(v [][]byte) (int, error) {
	n, err := c.UDPSession.WriteBuffers(v)
	if err != nil {
		_ = c.UDPSession.Close()
	}
	return n, err
}
