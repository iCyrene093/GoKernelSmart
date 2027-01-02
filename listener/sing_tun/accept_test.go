package sing_tun

import (
	"context"
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"
	"time"

	tun "github.com/metacubex/sing-tun"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

func TestStackFields(t *testing.T) {
	// fails when a new version of the library renames them
	for _, name := range []string{"tcpListener", "tcpListener6"} {
		require.NotNil(t, fieldOf[net.Listener](&tun.System{}, name), name)
	}
	for _, name := range []string{"tcpNat4", "tcpNat6"} {
		require.NotNil(t, fieldOf[*tun.TCPNat](&tun.System{}, name), name)
	}
	type mixed struct{ *tun.System }
	require.NotNil(t, fieldOf[net.Listener](&mixed{&tun.System{}}, "tcpListener"))
	require.Nil(t, fieldOf[net.Listener](&struct{}{}, "tcpListener"))
	require.Nil(t, fieldOf[net.Listener](nil, "tcpListener"))
}

type failingListener struct {
	net.Listener
	failures int
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.failures > 0 {
		l.failures--
		return nil, &net.OpError{Op: "accept", Err: os.NewSyscallError("accept4", syscall.EMFILE)}
	}
	return l.Listener.Accept()
}

type recordHandler chan M.Metadata

func (h recordHandler) NewConnection(ctx context.Context, conn net.Conn, metadata M.Metadata) error {
	h <- metadata
	return nil
}

func TestKeepAccepting(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nat := tun.NewNat(ctx, time.Minute)
	source, destination := netip.MustParseAddrPort("198.18.0.1:1000"), netip.MustParseAddrPort("1.1.1.1:443")
	port, err := nat.Lookup(source, destination)
	require.NoError(t, err)

	stack := &tun.System{}
	handler := make(recordHandler, 1)
	keepAccepting(ctx, stack, handler) // nothing to accept from
	*fieldOf[net.Listener](stack, "tcpListener") = &failingListener{Listener: l, failures: 3}
	*fieldOf[*tun.TCPNat](stack, "tcpNat4") = nat
	keepAccepting(ctx, stack, handler)

	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)}, Timeout: 5 * time.Second}
	conn, err := dialer.Dial("tcp4", l.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	select {
	case metadata := <-handler:
		require.Equal(t, source, metadata.Source.AddrPort())
		require.Equal(t, destination, metadata.Destination.AddrPort())
	case <-time.After(5 * time.Second):
		t.Fatal("not accepted")
	}
}
