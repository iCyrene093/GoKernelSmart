package iface

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeSocket struct {
	net.PacketConn
	closed int
}

func (s *fakeSocket) Close() error {
	s.closed++
	return nil
}

func TestCloseSockets(t *testing.T) {
	a := &fakeSocket{}
	WatchSocket(Link{"a", true}, a)
	stopped, otherFamily, other := &fakeSocket{}, &fakeSocket{}, &fakeSocket{}
	WatchSocket(Link{"a", true}, stopped)()
	defer WatchSocket(Link{"a", false}, otherFamily)()
	defer WatchSocket(Link{"b", true}, other)()
	lost := func(link Link, _ net.PacketConn) bool { return link == Link{"a", true} }
	require.Equal(t, 1, CloseSockets(lost))
	require.Zero(t, CloseSockets(lost))
	require.Equal(t, 1, a.closed)
	require.Zero(t, stopped.closed+otherFamily.closed+other.closed)
}
