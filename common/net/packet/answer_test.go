package packet

import (
	"net"
	"testing"
	"time"

	"github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

func TestAnswerWatch(t *testing.T) {
	var reports []bool
	overdue := func(w *AnswerWatch) { w.since.Add(-int64(answerTime)) }
	watch := NewAnswerWatch(func(answers bool) { reports = append(reports, answers) })
	watch.Check()
	watch.Sent()
	watch.Sent()
	watch.Check()
	watch.Received(0)
	require.Empty(t, reports, "too early")
	overdue(watch)
	watch.Sent()
	watch.Sent()
	watch.Check()
	require.Equal(t, []bool{false}, reports, "once")
	watch.Received(1)
	watch.Received(1)
	overdue(watch)
	watch.Sent()
	watch.Check()
	require.Equal(t, []bool{false, true}, reports)
}

func TestAnswerPacketConn(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	listen := func() net.PacketConn {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		return pc
	}
	for name, wrap := range map[string]func(pc net.PacketConn) net.PacketConn{
		"socket":  NewLenientPacketConn,
		"generic": func(pc net.PacketConn) net.PacketConn { return struct{ net.PacketConn }{pc} },
	} {
		t.Run(name, func(t *testing.T) {
			reports := make(chan bool, 4)
			pc := NewAnswerPacketConn(wrap(listen()), NewAnswerWatch(func(answers bool) { reports <- answers }))
			if name == "socket" {
				require.Implements(t, (*quic.OOBCapablePacketConn)(nil), pc)
			}
			_, err := pc.WriteTo([]byte("a"), server.LocalAddr())
			require.NoError(t, err)
			buf := make([]byte, 10)
			_, addr, err := server.ReadFrom(buf)
			require.NoError(t, err)
			require.Empty(t, reports)
			_, err = server.WriteTo([]byte("b"), addr)
			require.NoError(t, err)
			_ = pc.SetReadDeadline(time.Now().Add(5 * time.Second))
			n, _, err := pc.ReadFrom(buf)
			require.NoError(t, err)
			require.Equal(t, "b", string(buf[:n]))
			require.True(t, <-reports)
			require.NoError(t, pc.Close())
			require.Empty(t, reports)
		})
	}
}

func TestAnswerConn(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer server.Close()
	conn, err := net.Dial("udp", server.LocalAddr().String())
	require.NoError(t, err)
	var reports []bool
	watch := NewAnswerWatch(func(answers bool) { reports = append(reports, answers) })
	conn = NewAnswerConn(conn, watch)
	_, err = conn.Write([]byte("a"))
	require.NoError(t, err)
	watch.since.Add(-int64(answerTime))
	require.NoError(t, conn.Close())
	require.Equal(t, []bool{false}, reports)
}
