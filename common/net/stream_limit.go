package net

import (
	"context"
	"errors"
	"time"
)

// ErrStreamLimit tells that the peer allows no more streams on a connection for now.
var ErrStreamLimit = errors.New("too many open streams")

// streamLimitWait is enough for a peer to learn that another stream just ended.
const streamLimitWait = time.Second

// OpenStream calls open, which waits until the peer allows another stream. That can take as
// long as the streams of a connection last, so it returns ErrStreamLimit after a moment.
func OpenStream[T any](ctx context.Context, open func(ctx context.Context) (T, error)) (T, error) {
	openCtx, cancel := context.WithTimeout(ctx, streamLimitWait)
	defer cancel()
	stream, err := open(openCtx)
	if err != nil && ctx.Err() == nil && openCtx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
		err = ErrStreamLimit
	}
	return stream, err
}
