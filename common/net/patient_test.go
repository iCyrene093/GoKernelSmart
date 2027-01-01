package net

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPatientWriteConn(t *testing.T) {
	ours, theirs := net.Pipe() // writes block until they are read
	defer ours.Close()
	defer theirs.Close()
	conn := NewPatientWriteConn(ours, 300*time.Millisecond)

	start := time.Now()
	require.NoError(t, conn.SetWriteDeadline(start.Add(50*time.Millisecond)))
	_, err := conn.Write([]byte("x"))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)

	// a deadline in the past still stops a write at once
	start = time.Now()
	require.NoError(t, conn.SetWriteDeadline(start.Add(-time.Second)))
	_, err = conn.Write([]byte("x"))
	require.True(t, errors.Is(err, os.ErrDeadlineExceeded))
	require.Less(t, time.Since(start), 200*time.Millisecond)

	// and reads are not affected
	start = time.Now()
	require.NoError(t, conn.SetDeadline(start.Add(50*time.Millisecond)))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Less(t, time.Since(start), 250*time.Millisecond)
}
