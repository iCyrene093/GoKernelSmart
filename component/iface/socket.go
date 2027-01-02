package iface

import (
	"net"
	"sync"
)

// Link is an interface that has an address of a family.
type Link struct {
	Name string
	Is4  bool
}

var (
	socketsMu sync.Mutex
	sockets   = map[*socket]struct{}{}
)

type socket struct {
	link Link
	conn net.PacketConn
}

// WatchSocket is for a UDP socket that is bound to an interface, and for a protocol that
// doesn't notice for long when nothing can leave by it anymore. It has no address of its own
// that could tell. The returned function must be called when the socket is closed.
func WatchSocket(link Link, conn net.PacketConn) (closed func()) {
	s := &socket{link: link, conn: conn}
	socketsMu.Lock()
	sockets[s] = struct{}{}
	socketsMu.Unlock()
	return func() {
		socketsMu.Lock()
		delete(sockets, s)
		socketsMu.Unlock()
	}
}

// CloseSockets closes the watched sockets that are lost, and returns how many.
func CloseSockets(lost func(link Link, conn net.PacketConn) bool) (count int) {
	var closing []*socket
	socketsMu.Lock()
	for s := range sockets {
		if lost(s.link, s.conn) {
			delete(sockets, s)
			closing = append(closing, s)
		}
	}
	socketsMu.Unlock()
	for _, s := range closing {
		_ = s.conn.Close()
	}
	return len(closing)
}
