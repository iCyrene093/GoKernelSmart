package sing_tun

import (
	"context"
	"errors"
	"net"
	"reflect"
	"time"
	"unsafe"

	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/log"

	tun "github.com/metacubex/sing-tun"
	L "github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

// keepAccepting takes the TCP connections of a system or mixed stack together with the stack
// itself. Its own loop ends with the first error, running out of file descriptors for a moment
// is enough, and no TCP connection through the TUN would succeed from then on.
func keepAccepting(ctx context.Context, stack tun.Stack, handler N.TCPConnectionHandler) {
	for _, names := range [][2]string{{"tcpListener", "tcpNat4"}, {"tcpListener6", "tcpNat6"}} {
		listener, nat := fieldOf[net.Listener](stack, names[0]), fieldOf[*tun.TCPNat](stack, names[1])
		if listener != nil && *listener != nil && nat != nil && *nat != nil {
			go acceptLoop(ctx, inbound.NewRetryListener(*listener), *nat, handler)
		}
	}
}

// fieldOf finds an unexported field of the struct that owner points to, nil without it.
func fieldOf[T any](owner any, name string) *T {
	pointer := reflect.ValueOf(owner)
	if pointer.Kind() != reflect.Pointer || pointer.IsNil() || pointer.Elem().Kind() != reflect.Struct {
		return nil
	}
	field := pointer.Elem().FieldByName(name)
	if !field.IsValid() || field.Type() != reflect.TypeOf((*T)(nil)).Elem() {
		return nil
	}
	return (*T)(unsafe.Pointer(field.UnsafeAddr()))
}

// acceptLoop does what the loop of the stack does.
func acceptLoop(ctx context.Context, listener net.Listener, nat *tun.TCPNat, handler N.TCPConnectionHandler) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Errorln("[TUN] accept: %s", err)
			}
			return
		}
		session := nat.LookupBack(M.SocksaddrFromNet(conn.RemoteAddr()).Port)
		if session == nil {
			_ = conn.Close()
			continue
		}
		go func() {
			_ = handler.NewConnection(ctx, conn, M.Metadata{
				Source:      M.SocksaddrFromNetIP(session.Source),
				Destination: M.SocksaddrFromNetIP(session.Destination),
			})
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				_ = tcpConn.SetLinger(0)
			}
			_ = conn.Close()
		}()
	}
}

// redirectLogger slows down the accept loop of auto-redirect, which tries again at once and logs
// each time while there are no file descriptors left.
type redirectLogger struct{ L.ContextLogger }

func (l redirectLogger) Error(args ...any) {
	l.ContextLogger.Error(args...)
	for _, arg := range args {
		if err, ok := arg.(*net.OpError); ok && err.Op == "accept" && err.Temporary() {
			time.Sleep(200 * time.Millisecond)
		}
	}
}
