//go:build with_gvisor

// Package gvisor adjusts the gVisor stacks that our dependencies create.
package gvisor

import (
	"net"
	"reflect"
	"time"
	"unsafe"

	"github.com/metacubex/gvisor/pkg/tcpip"
	"github.com/metacubex/gvisor/pkg/tcpip/adapters/gonet"
	"github.com/metacubex/gvisor/pkg/tcpip/stack"
	"github.com/metacubex/gvisor/pkg/tcpip/transport/tcp"
)

// DisableRACK turns off the RACK loss detection of the stack that owner, a pointer to a
// struct, keeps in its field "stack". After an interruption of only a second a sender
// that uses it gets stuck at a few KB/s, for as long as the connection lasts. Tailscale
// doesn't use it either.
func DisableRACK(owner any) {
	if s := stackOf(owner); s != nil {
		recovery := tcpip.TCPRecovery(0)
		s.SetTransportProtocolOption(tcp.ProtocolNumber, &recovery)
	}
}

// stackOf returns nil if there is none, the owners don't offer another way to get it.
func stackOf(owner any) *stack.Stack {
	value := reflect.ValueOf(owner)
	if value.Kind() != reflect.Pointer || value.IsNil() || value.Elem().Kind() != reflect.Struct {
		return nil
	}
	field := value.Elem().FieldByName("stack")
	if !field.IsValid() || field.Type() != reflect.TypeOf((*stack.Stack)(nil)) {
		return nil
	}
	return (*stack.Stack)(field.UnsafePointer())
}

const keepAlivePeriod = 15 * time.Second

// EnableKeepAlive lets a connection end when the other side has forgotten about it, for
// example since the peer was restarted that forwards it. Without, one that only receives
// waits forever. sing-wireguard does the same for the connections of its stacks.
func EnableKeepAlive(conn net.Conn) {
	tcpConn, ok := conn.(*gonet.TCPConn)
	if !ok || tcpConn == nil {
		return
	}
	endpoint := endpointOf(tcpConn)
	if endpoint == nil {
		return
	}
	idle, interval := tcpip.KeepaliveIdleOption(keepAlivePeriod), tcpip.KeepaliveIntervalOption(keepAlivePeriod)
	_ = endpoint.SetSockOpt(&idle)
	_ = endpoint.SetSockOpt(&interval)
	endpoint.SocketOptions().SetKeepAlive(true)
}

// endpointOf returns nil if there is none, gonet doesn't offer another way to get it.
func endpointOf(conn *gonet.TCPConn) tcpip.Endpoint {
	field := reflect.ValueOf(conn).Elem().FieldByName("ep")
	if !field.IsValid() {
		return nil
	}
	endpoint, _ := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface().(tcpip.Endpoint)
	return endpoint
}
