package httpht

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Several pushes can wait for room at a time. One read may make room for all of them, and
// the one that wakes up may not be the one that the reader waits for.
func TestPushesWaitingForRoom(t *testing.T) {
	s := NewServer("key", nil)
	c := s.conn([16]byte{1}, true, "client")
	defer c.Close()
	body := bytes.Repeat([]byte{1}, maxPush)
	var seq uint32
	for ; seq < maxBuffer/maxPush; seq++ {
		require.True(t, c.push(context.Background(), seq, body))
	}

	gone, cancel := context.WithCancel(context.Background())
	pushed := make(chan bool, pushers)
	push := func(ctx context.Context, seq uint32) {
		go func() { pushed <- c.push(ctx, seq, body) }()
		time.Sleep(20 * time.Millisecond) // they wake up in this order
	}
	push(gone, seq+3)
	push(context.Background(), seq+1)
	push(context.Background(), seq+2)
	push(context.Background(), seq)
	cancel()
	require.False(t, <-pushed)

	read := make(chan int)
	go func() {
		buf := make([]byte, 2*maxBuffer)
		for {
			n, err := c.Read(buf)
			if err != nil {
				return
			}
			read <- n
		}
	}()
	for left := maxBuffer + 3*maxPush; left > 0; {
		select {
		case n := <-read:
			left -= n
		case <-time.After(5 * time.Second):
			t.Fatalf("%d bytes are missing", left)
		}
	}
	for i := 0; i < 3; i++ {
		require.True(t, <-pushed)
	}
}
