package contextutils

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWithPatience(t *testing.T) {
	for _, test := range []struct {
		wait time.Duration
		err  error
	}{{0, context.Canceled}, {100 * time.Millisecond, context.DeadlineExceeded}} {
		type key struct{}
		parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), key{}, 1))
		ctx, cancel := WithPatience(parent, 50*time.Millisecond)
		child, cancelChild := context.WithCancel(ctx)
		require.Equal(t, 1, child.Value(key{}))
		require.NoError(t, ctx.Err())
		time.Sleep(test.wait)
		cancelParent()
		<-child.Done()
		require.Equal(t, test.err, child.Err())
		require.Equal(t, test.err, ctx.Err())
		cancel()
		require.Equal(t, test.err, ctx.Err())
		cancelChild()
	}

	parent, cancelParent := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelParent()
	ctx, cancel := WithPatience(parent, time.Minute)
	_, hasDeadline := ctx.Deadline()
	require.True(t, hasDeadline)
	<-ctx.Done()
	require.Equal(t, context.DeadlineExceeded, ctx.Err())
	cancel()

	ctx, cancel = WithPatience(context.Background(), 0)
	cancel()
	<-ctx.Done()
	require.Equal(t, context.Canceled, ctx.Err())
}
