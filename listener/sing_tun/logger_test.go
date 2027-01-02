package sing_tun

import (
	"errors"
	"io/fs"
	"net"
	"syscall"
	"testing"

	E "github.com/metacubex/sing/common/exceptions"
	"github.com/stretchr/testify/require"
)

func TestPatience(t *testing.T) {
	require.Zero(t, patience(errors.New("other")))
	require.Zero(t, patience(E.Cause(syscall.EBADF, "read packet")))
	require.NotZero(t, patience(&net.OpError{Op: "accept", Err: syscall.EMFILE}))
	require.NotZero(t, patience(E.Cause(&fs.PathError{Op: "read", Path: "tun", Err: errors.New("not pollable")}, "read packet")))
}
