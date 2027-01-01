package mptcp

import (
	"net"
	"net/netip"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

// dialed has the connections that were dialed with MPTCP, by the address they were dialed
// from. It is the only one that they ever tell.
var dialed = registry{conns: make(map[netip.AddrPort]*net.TCPConn)}

type registry struct {
	mu    sync.Mutex
	conns map[netip.AddrPort]*net.TCPConn
	sweep int // size to look for closed connections at
}

// Track is called with each connection that was dialed with MPTCP enabled.
func Track(conn net.Conn) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	local, ok := tcpConn.LocalAddr().(*net.TCPAddr)
	if !ok {
		return
	}
	dialed.mu.Lock()
	defer dialed.mu.Unlock()
	if len(dialed.conns) >= dialed.sweep {
		for addr, conn := range dialed.conns {
			if _, open := otherPaths(conn); !open {
				delete(dialed.conns, addr)
			}
		}
		dialed.sweep = 2*len(dialed.conns) + 64
	}
	dialed.conns[unmap(local.AddrPort())] = tcpConn
}

// HasOtherPath reports whether the connection that was dialed from this address goes on
// without it, as it uses another path as well.
func HasOtherPath(local netip.AddrPort) bool {
	dialed.mu.Lock()
	conn := dialed.conns[unmap(local)]
	dialed.mu.Unlock()
	if conn == nil {
		return false
	}
	paths, _ := otherPaths(conn)
	return paths > 0
}

func unmap(addr netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(addr.Addr().Unmap().WithZone(""), addr.Port())
}

// otherPaths returns the number of subflows besides the first, none for a connection that
// uses TCP because the peer or the path doesn't support MPTCP.
func otherPaths(conn *net.TCPConn) (paths uint8, open bool) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, false
	}
	var (
		info   int
		optErr error
	)
	const mptcpInfo = 1 // MPTCP_INFO
	if err = raw.Control(func(fd uintptr) {
		info, optErr = unix.GetsockoptInt(int(fd), unix.SOL_MPTCP, mptcpInfo)
	}); err != nil {
		return 0, false
	}
	if optErr != nil {
		return 0, true
	}
	head := int32(info)
	return *(*uint8)(unsafe.Pointer(&head)), true // mptcpi_subflows is the first byte
}
