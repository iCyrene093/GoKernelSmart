package outbound

import (
	"context"
	"net"
	"testing"

	"github.com/metacubex/mihomo/component/iface"
	"github.com/stretchr/testify/require"
)

func TestHandoverBusyAtLimit(t *testing.T) {
	s, clients := newTestSharedClient(t)
	defer s.Close()
	var active []net.Conn
	for i := 0; i <= maxRetiredClients; i++ {
		stream, err := s.Dial(context.Background(), (*testClient).dial)
		require.NoError(t, err)
		active = append(active, stream)
		iface.NotifyChange()
	}

	old := s.current.client
	stream, err := s.Dial(context.Background(), (*testClient).dial)
	require.NoError(t, err)
	defer stream.Close()
	require.NotSame(t, old, s.current.client)
	require.Len(t, *clients, maxRetiredClients+2)
	for i, stream := range active {
		require.Zero(t, (*clients)[i].closed)
		require.NoError(t, stream.Close())
		require.Equal(t, 1, (*clients)[i].closed)
	}
	require.Empty(t, s.retired)
}
