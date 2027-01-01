package net

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenStream(t *testing.T) {
	blocked := func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	start := time.Now()
	_, err := OpenStream(context.Background(), blocked)
	require.ErrorIs(t, err, ErrStreamLimit)
	require.Less(t, time.Since(start), 3*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = OpenStream(ctx, blocked)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	failed := errors.New("failed")
	_, err = OpenStream(context.Background(), func(context.Context) (int, error) { return 0, failed })
	require.ErrorIs(t, err, failed)

	stream, err := OpenStream(context.Background(), func(context.Context) (int, error) { return 1, nil })
	require.NoError(t, err)
	require.Equal(t, 1, stream)
}
