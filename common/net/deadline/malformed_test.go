package deadline

import (
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/net/packet"

	"github.com/metacubex/sing/common/buf"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

type malformedConn struct{ net.PacketConn }

func (malformedConn) ReadFrom([]byte) (int, net.Addr, error)         { panic("bad frame") }
func (malformedConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error)    { panic("bad frame") }
func (malformedConn) WritePacket(b *buf.Buffer, _ M.Socksaddr) error { b.Release(); return nil }
func (malformedConn) SetReadDeadline(time.Time) error                { return nil }

// The reads with a deadline run in goroutines of their own.
func TestMalformedPacketIsAnError(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		newConn := func() packet.EnhanceSingPacketConn {
			pc := NewEnhanceSingPacketConn(packet.NewThreadSafePacketConn(malformedConn{}).(packet.EnhanceSingPacketConn))
			if deadline {
				require.NoError(t, pc.SetReadDeadline(time.Now().Add(5*time.Second)))
			}
			return pc
		}
		_, _, err := newConn().ReadFrom(make([]byte, 100))
		require.ErrorContains(t, err, "malformed")
		_, _, _, err = newConn().WaitReadFrom()
		require.ErrorContains(t, err, "malformed")
		buffer := buf.NewPacket()
		_, err = newConn().ReadPacket(buffer)
		require.ErrorContains(t, err, "malformed")
		buffer.Release()
	}
}
