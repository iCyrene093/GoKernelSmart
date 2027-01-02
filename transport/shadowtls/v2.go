package shadowtls

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/log"

	"golang.org/x/exp/slices"
)

const (
	hashSize = 8
	// maxSums is how many of its last hashes a server accepts.
	maxSums = 32
	// finishTimeout is for the rest of a record that the handshake server began.
	finishTimeout = 5 * time.Second
)

var errHandshakeRelayed = errors.New("shadow-tls: handshake relayed")

// recordTracker finds the ends of the TLS records in a stream.
type recordTracker struct {
	header [tlsHeaderSize]byte
	offset int // what is there of the header, if it is incomplete
	left   int // what is missing of the payload
}

func (r *recordTracker) complete() bool {
	return r.offset == 0 && r.left == 0
}

// step returns how much of p belongs to the current record.
func (r *recordTracker) step(p []byte) int {
	used := 0
	if r.left == 0 {
		used = copy(r.header[r.offset:], p)
		r.offset += used
		if r.offset < tlsHeaderSize {
			return used
		}
		r.offset = 0
		r.left = int(binary.BigEndian.Uint16(r.header[3:]))
	}
	n := len(p) - used
	if n > r.left {
		n = r.left
	}
	r.left -= n
	return used + n
}

// hashReadConn is what the client has its TLS handshake on.
//
// The handshake server may go on after the handshake, mostly with session tickets and with
// the HTTP/2 settings. That arrives until the shadow-tls server got the hash in our first
// write, and the records of the proxy look the same. So the TLS client gets to see them: it
// fails on the first one which isn't from the handshake server.
type hashReadConn struct {
	net.Conn
	reader *bufio.Reader
	record recordTracker

	mu   sync.Mutex // after the handshake, for hmac
	hmac hash.Hash

	tlsConn net.Conn // set after the handshake
	input   []byte   // what it can read then
}

func newHashReadConn(conn net.Conn, password string) *hashReadConn {
	c := &hashReadConn{Conn: conn, hmac: hmac.New(sha1.New, []byte(password))}
	c.reader = bufio.NewReaderSize(readerFunc(c.readConn), 16*1024)
	return c
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func (c *hashReadConn) readConn(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	_, _ = c.hmac.Write(p[:n])
	for p = p[:n]; len(p) > 0; {
		p = p[c.record.step(p):]
	}
	return n, err
}

func (c *hashReadConn) Read(p []byte) (int, error) {
	if c.tlsConn == nil {
		return c.reader.Read(p)
	}
	if len(c.input) == 0 {
		return 0, os.ErrDeadlineExceeded // the TLS client can go on with the next record
	}
	n := copy(p, c.input)
	c.input = c.input[n:]
	return n, nil
}

func (c *hashReadConn) Write(p []byte) (int, error) {
	if c.tlsConn != nil { // like an alert because of a record of the proxy
		return len(p), nil
	}
	return c.Conn.Write(p)
}

// finishHandshake makes sure that the hash is for complete records.
func (c *hashReadConn) finishHandshake(ctx context.Context, tlsConn net.Conn) (err error) {
	if !c.record.complete() {
		defer N.SetupContextForConn(ctx, c.Conn)(&err)
		for !c.record.complete() {
			if _, err = c.reader.Peek(c.reader.Buffered() + 1); err != nil {
				return err
			}
		}
	}
	input := make([]byte, c.reader.Buffered())
	if _, err = io.ReadFull(c.reader, input); err != nil {
		return err
	}
	c.reader = nil
	c.tlsConn = tlsConn
	c.accepts(input)
	return nil
}

// accepts tells whether the records are from the handshake server.
func (c *hashReadConn) accepts(records []byte) bool {
	c.input = records
	var discarded [512]byte
	for {
		if _, err := c.tlsConn.Read(discarded[:]); err != nil {
			return errors.Is(err, os.ErrDeadlineExceeded)
		}
	}
}

func (c *hashReadConn) addSum(record []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = c.hmac.Write(record)
}

func (c *hashReadConn) Sum() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.hmac.Sum(nil)[:hashSize]...)
}

// hashWriteConn relays what the handshake server sends to the client.
type hashWriteConn struct {
	net.Conn
	mu       sync.Mutex
	hmac     hash.Hash
	sums     [][]byte // the last ones, newest at the end
	record   recordTracker
	finished bool
}

func newHashWriteConn(conn net.Conn, password string) *hashWriteConn {
	return &hashWriteConn{Conn: conn, hmac: hmac.New(sha1.New, []byte(password))}
}

func (c *hashWriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished {
		if c.record.complete() {
			return 0, errHandshakeRelayed
		}
		n, err := c.Conn.Write(p[:c.record.step(p)])
		if err == nil && c.record.complete() {
			err = errHandshakeRelayed
		}
		return n, err
	}
	n, err := c.Conn.Write(p)
	if c.hmac != nil {
		// What the client has read by then ends with a record, or with one of these writes.
		for p = p[:n]; len(p) > 0; {
			used := c.record.step(p)
			_, _ = c.hmac.Write(p[:used])
			p = p[used:]
			if len(c.sums) == maxSums {
				c.sums = append(c.sums[:0], c.sums[1:]...)
			}
			c.sums = append(c.sums, c.hmac.Sum(nil)[:hashSize])
		}
	}
	return n, err
}

// matches tells whether the client sent the hash of what it got from the handshake server.
// More may have been sent to it in the meantime.
func (c *hashWriteConn) matches(sum []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.sums) - 1; i >= 0; i-- {
		if bytes.Equal(c.sums[i], sum) {
			return true
		}
	}
	return false
}

// finish ends the relay. The records of the proxy can only follow a complete one.
func (c *hashWriteConn) finish(handshakeConn net.Conn, relayed <-chan error) error {
	c.mu.Lock()
	c.finished = true
	complete := c.record.complete()
	c.mu.Unlock()
	if !complete {
		_ = handshakeConn.SetReadDeadline(time.Now().Add(finishTimeout))
		<-relayed
	}
	_ = handshakeConn.Close()
	if complete {
		<-relayed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.record.complete() {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (c *hashWriteConn) Fallback() {
	c.mu.Lock()
	c.hmac = nil
	c.sums = nil
	c.mu.Unlock()
}

type shadowConn struct {
	net.Conn
	input            []byte // to read before the rest of Conn
	readRemaining    int
	readHeader       [tlsHeaderSize]byte
	readHeaderOffset int
	writeMu          sync.Mutex
}

func newConn(conn net.Conn) *shadowConn {
	return &shadowConn{Conn: conn}
}

func (c *shadowConn) readConn(p []byte) (int, error) {
	if len(c.input) == 0 {
		return c.Conn.Read(p)
	}
	n := copy(p, c.input)
	if c.input = c.input[n:]; len(c.input) == 0 {
		c.input = nil
	}
	return n, nil
}

func (c *shadowConn) Read(p []byte) (int, error) {
	if c.readRemaining > 0 {
		if len(p) > c.readRemaining {
			p = p[:c.readRemaining]
		}
		n, err := c.readConn(p)
		c.readRemaining -= n
		return n, err
	}
	// Keep an incomplete header so a read deadline only interrupts the current Read.
	for c.readHeaderOffset < tlsHeaderSize {
		n, err := c.readConn(c.readHeader[c.readHeaderOffset:])
		c.readHeaderOffset += n
		if err != nil && c.readHeaderOffset < tlsHeaderSize {
			if err == io.EOF && c.readHeaderOffset > 0 {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
	}
	c.readHeaderOffset = 0
	if c.readHeader[0] != applicationData {
		return 0, fmt.Errorf("shadow-tls: unexpected TLS record type: %d", c.readHeader[0])
	}
	length := int(binary.BigEndian.Uint16(c.readHeader[3:]))
	readLength := len(p)
	if readLength > length {
		readLength = length
	}
	n, err := c.readConn(p[:readLength])
	c.readRemaining = length - n
	return n, err
}

func (c *shadowConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	total := len(p)
	if total == 0 {
		if err := c.writeRecord(nil); err != nil {
			return 0, err
		}
		return 0, nil
	}
	for len(p) > 0 {
		length := len(p)
		if length > maxTLSPlaintext {
			length = maxTLSPlaintext
		}
		if err := c.writeRecord(p[:length]); err != nil {
			return total - len(p), err
		}
		p = p[length:]
	}
	return total, nil
}

func (c *shadowConn) writeRecord(p []byte) error {
	var header [tlsHeaderSize]byte
	header[0] = applicationData
	header[1] = 3
	header[2] = 3
	binary.BigEndian.PutUint16(header[3:], uint16(len(p)))
	return writeBuffers(c.Conn, header[:], p)
}

func (c *shadowConn) Upstream() any { return c.Conn }

type clientConn struct {
	*shadowConn
	mu        sync.Mutex
	hashConn  *hashReadConn // until the first write
	handshake *hashReadConn // until the first record of the proxy was read
	record    []byte        // the one that may be from the handshake server
	tracker   recordTracker
}

func newClientConn(hashConn *hashReadConn) *clientConn {
	return &clientConn{shadowConn: newConn(hashConn.Conn), hashConn: hashConn, handshake: hashConn}
}

func (c *clientConn) Read(p []byte) (int, error) {
	for c.handshake != nil {
		// A read deadline only interrupts this.
		if err := c.readRecord(); err != nil {
			return 0, err
		}
		if c.handshake.accepts(c.record) {
			c.handshake.addSum(c.record)
			c.record = c.record[:0]
			continue
		}
		c.input, c.record, c.handshake = c.record, nil, nil
	}
	return c.shadowConn.Read(p)
}

func (c *clientConn) readRecord() error {
	for len(c.record) == 0 || !c.tracker.complete() {
		missing := c.tracker.left
		if missing == 0 {
			missing = tlsHeaderSize - c.tracker.offset
		}
		c.record = slices.Grow(c.record, missing)
		b := c.record[len(c.record) : len(c.record)+missing]
		n, err := c.Conn.Read(b)
		c.record = c.record[:len(c.record)+n]
		if n > 0 {
			c.tracker.step(b[:n])
			continue
		}
		if err != nil {
			if err == io.EOF && len(c.record) > 0 {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
	}
	return nil
}

func (c *clientConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hashConn == nil {
		return c.shadowConn.Write(p)
	}
	prefixed := make([]byte, hashSize+len(p))
	copy(prefixed, c.hashConn.Sum())
	copy(prefixed[hashSize:], p)
	c.hashConn = nil
	if _, err := c.shadowConn.Write(prefixed); err != nil {
		return 0, err
	}
	return len(p), nil
}

func copyUntilHandshakeFinishedV2(dst net.Conn, src io.Reader, hashConn *hashWriteConn, fallbackAfter int) ([]byte, error) {
	applicationDataCount := 0
	for {
		frame, err := readFrame(src)
		if err != nil {
			return nil, err
		}
		if frame[0] == applicationData {
			payload := frame[tlsHeaderSize:]
			if len(payload) >= hashSize && hashConn.matches(payload[:hashSize]) {
				return append([]byte(nil), payload[hashSize:]...), nil
			}
			log.Debugln("[ShadowTLS] hashcode mismatch")
			applicationDataCount++
		}
		if _, err = dst.Write(frame); err != nil {
			return nil, err
		}
		if applicationDataCount > fallbackAfter {
			return nil, os.ErrPermission
		}
	}
}
