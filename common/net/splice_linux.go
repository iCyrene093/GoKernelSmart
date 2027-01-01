package net

import (
	"fmt"
	"io"
	"syscall"

	"github.com/metacubex/sing/common/network"
	"golang.org/x/sys/unix"
)

const (
	splicePipeSize = 1 << 20
	sparePipes     = 32
)

type splicePipe struct{ r, w int }

// Pipes are only used while there is data to forward, so a few are enough for many connections.
var splicePipes = make(chan splicePipe, sparePipes)

func getSplicePipe() (splicePipe, error) {
	select {
	case p := <-splicePipes:
		return p, nil
	default:
	}
	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_CLOEXEC|unix.O_NONBLOCK); err != nil {
		return splicePipe{}, err
	}
	_, _ = unix.FcntlInt(uintptr(fds[0]), unix.F_SETPIPE_SZ, splicePipeSize)
	return splicePipe{fds[0], fds[1]}, nil
}

func (p splicePipe) close() {
	_ = unix.Close(p.r)
	_ = unix.Close(p.w)
}

// put gives back a pipe that is empty.
func (p splicePipe) put() {
	select {
	case splicePipes <- p:
	default:
		p.close()
	}
}

// spliceConn forwards data without copying it to the process. A connection that waits for data
// holds no pipe. Two for each connection would make six open files of the two that a connection
// needs, and systems with a limit of 4096 could only have 680 connections.
//
// If it can't or not any more, handled is false and the remaining data has to be copied.
func spliceConn(destination, source syscall.Conn, readCounters, writeCounters []network.CountFunc) (handled bool, n int64, err error) {
	src, err := source.SyscallConn()
	if err != nil {
		return false, 0, nil
	}
	dst, err := destination.SyscallConn()
	if err != nil {
		return false, 0, nil
	}

	var (
		pipe    splicePipe
		pipeErr error
		size    int // of the data in the pipe
		opErr   error
	)
	read := func(fd uintptr) (done bool) {
		if pipe, pipeErr = getSplicePipe(); pipeErr != nil {
			return true
		}
		size, opErr = spliceOnce(int(fd), pipe.w, splicePipeSize)
		if size > 0 {
			return true
		}
		pipe.put()
		return opErr != unix.EAGAIN
	}
	write := func(fd uintptr) (done bool) {
		for size > 0 {
			var written int
			if written, opErr = spliceOnce(pipe.r, int(fd), size); opErr != nil {
				return opErr != unix.EAGAIN
			}
			if written == 0 {
				opErr = io.ErrShortWrite
				return true
			}
			size -= written
		}
		return true
	}

	for {
		if err = src.Read(read); err != nil {
			return true, n, fmt.Errorf("splice read: %w", err)
		}
		switch {
		case pipeErr != nil: // no more files can be opened
			return false, n, nil
		case opErr == unix.EINVAL || opErr == unix.ENOSYS: // not for this kind of connection
			return false, n, nil
		case opErr != nil:
			return true, n, fmt.Errorf("splice read: %w", opErr)
		case size == 0:
			return true, n, nil
		}
		received := int64(size)
		if err = dst.Write(write); err == nil {
			err = opErr
		}
		if err != nil {
			pipe.close()
			return true, n, fmt.Errorf("splice write: %w", err)
		}
		pipe.put()
		n += received
		count(received, readCounters, writeCounters)
	}
}

func spliceOnce(from, to, max int) (int, error) {
	for {
		n, err := unix.Splice(from, nil, to, nil, max, unix.SPLICE_F_NONBLOCK|unix.SPLICE_F_MOVE)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		return int(n), nil
	}
}
