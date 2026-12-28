package tuic

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/transport/tuic/types"

	"github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

func TestHandoverWaiterDeadline(t *testing.T) {
	for name, newClient := range map[string]func(DialFunc) Client{
		"v4": func(dial DialFunc) Client { return NewClientV4(&ClientOptionV4{}, false, dial) },
		"v5": func(dial DialFunc) Client { return NewClientV5(&ClientOptionV5{}, false, dial) },
	} {
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			leader := make(chan error, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c := newClient(func(ctx context.Context) (*quic.Conn, error) {
				select {
				case <-entered:
					return nil, errors.New("unexpected duplicate dial")
				default:
					close(entered)
				}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			go func() {
				_, err := c.DialContext(ctx, nil)
				leader <- err
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			waitCtx, stop := context.WithTimeout(ctx, 20*time.Millisecond)
			defer stop()
			_, err := c.DialContext(waitCtx, nil)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NoError(t, ctx.Err(), "waiter blocked until the first dial timed out")

			c.Close()
			select {
			case err := <-leader:
				require.ErrorIs(t, err, context.Canceled)
			case <-ctx.Done():
				t.Fatal("close did not cancel the first dial")
			}
			_, err = c.DialContext(ctx, nil)
			require.ErrorIs(t, err, types.ClientClosed)
		})
	}
}
