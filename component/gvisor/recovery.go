//go:build with_gvisor

// Package gvisor adjusts the gVisor stacks that our dependencies create.
package gvisor

import (
	"reflect"

	"github.com/metacubex/gvisor/pkg/tcpip"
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
