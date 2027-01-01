package packet

import (
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

type bufferConn struct {
	net.Conn
	limit, read, write int
}

func (c *bufferConn) SetReadBuffer(n int) error {
	if n > c.limit {
		return errors.New("no buffer space available")
	}
	c.read = n
	return nil
}

func (c *bufferConn) SetWriteBuffer(n int) error {
	c.write = n
	return nil
}

func TestGrowSocketBuffers(t *testing.T) {
	c := &bufferConn{limit: 3 << 20}
	GrowSocketBuffers(c)
	require.Equal(t, 2<<20, c.read)
	require.Equal(t, socketBufferSize, c.write)
	GrowSocketBuffers(&bufferConn{})
	GrowSocketBuffers(nil)
}
