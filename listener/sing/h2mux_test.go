package sing

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"

	mux "github.com/metacubex/sing-mux"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/network"
	"github.com/stretchr/testify/require"
)

type relayTunnel struct {
	C.Tunnel
	delay time.Duration
}

// HandleTCPConn relays to a server that answers after the delay and then closes.
func (r relayTunnel) HandleTCPConn(conn net.Conn, _ *C.Metadata) {
	left, right := N.Pipe()
	go func() {
		_, _ = right.Read(make([]byte, 1))
		time.Sleep(r.delay)
		_, _ = right.Write([]byte("hello"))
		_ = right.Close()
	}()
	N.Relay(conn, left)
}

type muxDialer struct{ handler *ListenerHandler }

func (d muxDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer l.Close()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		return nil, err
	}
	s, err := l.Accept()
	if err != nil {
		return nil, err
	}
	go d.handler.NewConnection(context.Background(), s, M.Metadata{Destination: mux.Destination})
	return c, nil
}

func (d muxDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

func TestMuxEndOfStream(t *testing.T) {
	handler, err := NewListenerHandler(ListenerConfig{Tunnel: relayTunnel{}, Type: C.INNER})
	require.NoError(t, err)
	for _, protocol := range []string{"h2mux", "smux", "yamux"} {
		t.Run(protocol, func(t *testing.T) {
			client, err := mux.NewClient(mux.Options{Dialer: muxDialer{handler}, Protocol: protocol})
			require.NoError(t, err)
			defer client.Close()
			conn, err := client.DialContext(context.Background(), network.NetworkTCP, M.ParseSocksaddr("1.2.3.4:80"))
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.Write([]byte("x"))
			require.NoError(t, err)

			done := make(chan []byte, 1)
			go func() {
				data, _ := io.ReadAll(conn)
				done <- data
			}()
			select {
			case data := <-done:
				require.Equal(t, "hello", string(data))
			case <-time.After(5 * time.Second):
				t.Fatal("the end of the data was never seen")
			}
		})
	}
}

// The client must not have to wait for the target to know that the stream is open.
func TestMuxLateAnswer(t *testing.T) {
	handler, err := NewListenerHandler(ListenerConfig{Tunnel: relayTunnel{delay: 2 * time.Second}, Type: C.INNER})
	require.NoError(t, err)
	client, err := mux.NewClient(mux.Options{Dialer: muxDialer{handler}, Protocol: "h2mux", TCPTimeout: time.Second})
	require.NoError(t, err)
	defer client.Close()
	conn, err := client.DialContext(context.Background(), network.NetworkTCP, M.ParseSocksaddr("1.2.3.4:80"))
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("x"))
	require.NoError(t, err)
	data, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "hello", string(data))
}
