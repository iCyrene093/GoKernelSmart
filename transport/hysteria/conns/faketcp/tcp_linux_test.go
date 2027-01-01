//go:build linux && !no_fake_tcp
// +build linux,!no_fake_tcp

package faketcp

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The kernel sends SYN again for minutes if nobody answers.
func TestDialEndsWithContext(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	conn, err := Dial(ctx, "tcp", l.Addr().String())
	if err == nil {
		conn.Close()
	}
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
}
