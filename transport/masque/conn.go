package masque

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"github.com/metacubex/quic-go/quicvarint"
)

// clientConn is an HTTP/3 connection whose datagrams are left to datagramStream. The one of
// http3 hands them to a queue of their stream that has room for 32, and drops those that come
// before the reader runs. That was a quarter of the packets of a fast download. It begins with
// that as soon as it gets the settings of the server, so the streams that the server opens are
// handled here.
type clientConn struct {
	*http3.RawClientConn
	conn     *quic.Conn
	received chan struct{} // closed once settings is set
	settings http3.Settings
}

func newClientConn(tr *http3.Transport, conn *quic.Conn) *clientConn {
	c := &clientConn{
		RawClientConn: tr.NewRawClientConn(conn),
		conn:          conn,
		received:      make(chan struct{}),
	}
	go func() {
		for {
			stream, err := conn.AcceptUniStream(context.Background())
			if err != nil {
				return
			}
			go c.handleStream(stream)
		}
	}()
	return c
}

func (c *clientConn) ReceivedSettings() <-chan struct{} { return c.received }

// Settings must not be called before ReceivedSettings is closed.
func (c *clientConn) Settings() *http3.Settings { return &c.settings }

func (c *clientConn) handleStream(stream *quic.ReceiveStream) {
	reader := quicvarint.NewReader(stream)
	streamType, err := quicvarint.Read(reader)
	if err != nil {
		return
	}
	switch streamType {
	case 0x0: // control
		code, reason := c.handleControl(reader)
		_ = c.conn.CloseWithError(quic.ApplicationErrorCode(code), reason)
	case 0x2, 0x3: // QPACK, nothing follows as the dynamic table isn't used
	default:
		stream.CancelRead(quic.StreamErrorCode(http3.ErrCodeStreamCreationError))
	}
}

// handleControl returns when the connection can't go on.
func (c *clientConn) handleControl(reader quicvarint.Reader) (http3.ErrCode, string) {
	for first := true; ; {
		frameType, err := quicvarint.Read(reader)
		if err != nil {
			return http3.ErrCodeClosedCriticalStream, ""
		}
		length, err := quicvarint.Read(reader)
		if err != nil {
			return http3.ErrCodeClosedCriticalStream, ""
		}
		if frameType != 0x4 || !first { // the others don't matter for a tunnel that is open
			if _, err = io.CopyN(io.Discard, reader, int64(length)); err != nil {
				return http3.ErrCodeClosedCriticalStream, ""
			}
			continue
		}
		first = false
		if length > 8<<10 {
			return http3.ErrCodeExcessiveLoad, "too many settings"
		}
		payload := make([]byte, length)
		if _, err = io.ReadFull(reader, payload); err != nil {
			return http3.ErrCodeClosedCriticalStream, ""
		}
		for settings := bytes.NewReader(payload); settings.Len() > 0; {
			id, err := quicvarint.Read(settings)
			if err != nil {
				return http3.ErrCodeFrameError, ""
			}
			value, err := quicvarint.Read(settings)
			if err != nil {
				return http3.ErrCodeFrameError, ""
			}
			switch id {
			case 0x8:
				c.settings.EnableExtendedConnect = value == 1
			case 0x33:
				c.settings.EnableDatagrams = value == 1
			}
		}
		if c.settings.EnableDatagrams && !c.conn.ConnectionState().SupportsDatagrams.Remote {
			return http3.ErrCodeSettingsError, "missing QUIC Datagram support"
		}
		close(c.received)
	}
}

// datagramStream is the only stream of a connection that gets datagrams.
type datagramStream struct {
	*http3.RequestStream
	conn *quic.Conn
}

// ReceiveDatagram returns net.ErrClosed once the stream ended, whatever the reason.
func (s *datagramStream) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := s.conn.ReceiveDatagram(s.Context())
		if err != nil {
			return nil, fmt.Errorf("%w: %v", net.ErrClosed, err)
		}
		quarterStreamID, n, err := quicvarint.Parse(data)
		if err == nil && quarterStreamID == uint64(s.StreamID()/4) {
			return data[n:], nil
		}
	}
}
