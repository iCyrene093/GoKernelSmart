package proxydialer

import (
	"context"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type deadProxy struct {
	C.ProxyAdapter
	err error
}

func (p *deadProxy) DialContext(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
	<-ctx.Done()
	p.err = ctx.Err()
	return nil, p.err
}

// A group only notices that its node is dead when the dial takes no longer than others.
func TestDialHasTimeout(t *testing.T) {
	proxy := &deadProxy{}
	start := time.Now()
	_, err := New(proxy, false).DialContext(context.Background(), "tcp", "192.0.2.1:443")
	require.Error(t, err)
	require.Equal(t, context.DeadlineExceeded, proxy.err)
	require.Less(t, time.Since(start), C.DefaultTCPTimeout+time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = New(proxy, false).DialContext(ctx, "tcp", "192.0.2.1:443")
	require.Error(t, err)
	require.Equal(t, context.Canceled, proxy.err)
}
