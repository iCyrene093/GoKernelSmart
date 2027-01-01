package httputils

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

type closeBody struct {
	io.Reader
	closed chan struct{}
}

func (b *closeBody) Close() error {
	close(b.closed)
	return nil
}

func TestReleaseBody(t *testing.T) {
	const timeout = 50 * time.Millisecond
	for _, handler := range []string{"blocked", "returned", "returned first"} {
		ctx, cancel := context.WithCancel(context.Background())
		body := &closeBody{closed: make(chan struct{})}
		request := (&http.Request{Body: body}).WithContext(ctx)
		stop := releaseBody(request, timeout)
		if handler == "returned first" {
			stop()
		}
		select {
		case <-body.closed:
			require.Fail(t, "closed before the client left")
		case <-time.After(2 * timeout):
		}
		cancel()
		if handler == "returned" {
			stop()
		}
		select {
		case <-body.closed:
			require.Equal(t, "blocked", handler)
			stop()
		case <-time.After(4 * timeout):
			require.NotEqual(t, "blocked", handler)
		}
	}
}
