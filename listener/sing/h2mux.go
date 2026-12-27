package sing

import (
	"fmt"
	"net"

	N "github.com/metacubex/mihomo/common/net"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/network"
)

// h2MuxConn ends the whole stream when the write side is closed.
//
// The server side of h2mux claims that it can close the write side alone, but
// that does nothing: an HTTP/2 response only ends when its handler returns. The
// client would never see the end of the data and wait for it forever.
type h2MuxConn struct {
	N.ExtendedConn
}

func (c *h2MuxConn) CloseWrite() error       { return c.ExtendedConn.Close() }
func (c *h2MuxConn) Upstream() any           { return c.ExtendedConn }
func (c *h2MuxConn) ReaderReplaceable() bool { return true }
func (c *h2MuxConn) WriterReplaceable() bool { return true }

func wrapH2MuxConn(conn net.Conn) net.Conn {
	// the type is not exported
	c, ok := common.Cast[network.WriteCloser](conn)
	if !ok || fmt.Sprintf("%T", c) != "*mux.httpConn" {
		return conn
	}
	// The response header is only sent along with the first data, and a client that
	// has not seen it after a few seconds drops the stream: send it right away, a
	// target may take longer than that to answer.
	for u := any(conn); u != nil; {
		if fmt.Sprintf("%T", u) == "*mux.h2MuxConnWrapper" {
			_, _ = u.(net.Conn).Write(nil)
			break
		}
		upstream, ok := u.(common.WithUpstream)
		if !ok {
			break
		}
		u = upstream.Upstream()
	}
	return &h2MuxConn{N.NewExtendedConn(conn)}
}
