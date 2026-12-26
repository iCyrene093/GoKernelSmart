package xhttp

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

// A dial outlives the request that caused it.
func TestStuckDialEnds(t *testing.T) {
	old := dialTimeout
	dialTimeout = 200 * time.Millisecond
	defer func() { dialTimeout = old }()

	for _, alpn := range []string{"h2", "http/1.1"} {
		t.Run(alpn, func(t *testing.T) {
			ended := make(chan error, 10)
			rt := NewTransport(
				func(context.Context) (net.Conn, error) {
					client, server := net.Pipe()
					t.Cleanup(func() { _ = server.Close() })
					return client, nil
				},
				func(ctx context.Context, _ net.Conn, _ bool) (net.Conn, error) {
					select { // a server that accepts and then says nothing
					case <-ctx.Done():
						ended <- ctx.Err()
						return nil, ctx.Err()
					case <-time.After(5 * time.Second):
						ended <- nil
						return nil, net.ErrClosed
					}
				}, nil, []string{alpn}, 0, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/", nil)
			require.NoError(t, err)
			_, err = rt.RoundTrip(req)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			select {
			case err = <-ended:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case <-time.After(3 * time.Second):
				t.Fatal("the dial is still stuck")
			}
		})
	}
}
