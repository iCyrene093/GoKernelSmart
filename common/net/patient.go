package net

import (
	"net"
	"time"
)

// PatientWriteConn gives a blocked write more time than the user of the connection
// asked for. Yamux ends the whole session, with all of its streams, once a write
// blocks for five to ten seconds, which a short outage or a slow peer is enough for.
type PatientWriteConn struct {
	net.Conn
	patience time.Duration
}

func NewPatientWriteConn(conn net.Conn, patience time.Duration) *PatientWriteConn {
	return &PatientWriteConn{Conn: conn, patience: patience}
}

func (c *PatientWriteConn) SetDeadline(t time.Time) error {
	if err := c.Conn.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *PatientWriteConn) SetWriteDeadline(t time.Time) error {
	if time.Until(t) > 0 { // others stop a write at once, or for good
		t = t.Add(c.patience)
	}
	return c.Conn.SetWriteDeadline(t)
}

func (c *PatientWriteConn) Upstream() any { return c.Conn }

func (c *PatientWriteConn) ReaderReplaceable() bool { return true }

func (c *PatientWriteConn) WriterReplaceable() bool { return true }
