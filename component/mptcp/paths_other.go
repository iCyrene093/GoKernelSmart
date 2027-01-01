//go:build !linux

package mptcp

import (
	"net"
	"net/netip"
)

// Track does nothing, as MPTCP is only available on Linux.
func Track(conn net.Conn) {}

// HasOtherPath returns false, as MPTCP is only available on Linux.
func HasOtherPath(local netip.AddrPort) bool { return false }
