package httpmask

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type wsStreamConn struct {
	net.Conn
	state          ws.State
	reader         *wsutil.Reader
	controlHandler wsutil.FrameHandlerFunc
	readClosed     bool

	writeMu     sync.Mutex
	writeClosed bool
}

func newWSStreamConn(conn net.Conn, state ws.State) net.Conn {
	controlHandler := wsutil.ControlFrameHandler(conn, state)
	return &wsStreamConn{
		Conn:  conn,
		state: state,
		reader: &wsutil.Reader{
			Source: conn,
			State:  state,
		},
		controlHandler: controlHandler,
	}
}

func (c *wsStreamConn) Read(b []byte) (n int, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("websocket error: %v", v)
		}
	}()

	if c.readClosed {
		return 0, io.EOF
	}
	for {
		n, err = c.reader.Read(b)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if !errors.Is(err, wsutil.ErrNoFrameAdvance) {
			return n, err
		}

		hdr, err2 := c.reader.NextFrame()
		if err2 != nil {
			return 0, err2
		}
		if hdr.OpCode == ws.OpClose {
			// the peer has nothing more to send, but may still be reading
			c.readClosed = true
			return 0, io.EOF
		}
		if hdr.OpCode.IsControl() {
			if err := c.controlHandler(hdr, c.reader); err != nil {
				return 0, err
			}
			continue
		}
		if hdr.OpCode&(ws.OpBinary|ws.OpText) == 0 {
			if err := c.reader.Discard(); err != nil {
				return 0, err
			}
			continue
		}
	}
}

func (c *wsStreamConn) Write(b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeClosed {
		return 0, net.ErrClosed
	}
	if err := c.writeFrame(ws.NewBinaryFrame(b)); err != nil {
		return 0, err
	}
	return len(b), nil
}

// writeFrame uses one write per frame: reading answers a ping on the same
// connection, and its pong must not end up between the header and the payload.
func (c *wsStreamConn) writeFrame(frame ws.Frame) error {
	if c.state.ClientSide() {
		frame = ws.MaskFrame(frame) // masks a copy
	}
	data, err := ws.CompileFrame(frame)
	if err != nil {
		return err
	}
	_, err = c.Conn.Write(data)
	return err
}

// CloseWrite tells the peer with a close frame that no more data follows.
// The connection stays open for the data of the peer.
func (c *wsStreamConn) CloseWrite() error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeClosed {
		return nil
	}
	c.writeClosed = true
	return c.writeFrame(ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "")))
}

func (c *wsStreamConn) Close() error {
	if c.writeMu.TryLock() { // a stalled write must not hold up the close
		if !c.writeClosed {
			c.writeClosed = true
			_ = c.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			_ = c.writeFrame(ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "")))
		}
		c.writeMu.Unlock()
	}
	return c.Conn.Close()
}
