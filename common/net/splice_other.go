//go:build !linux

package net

import (
	"syscall"

	"github.com/metacubex/sing/common/network"
)

func spliceConn(destination, source syscall.Conn, readCounters, writeCounters []network.CountFunc) (handled bool, n int64, err error) {
	return false, 0, nil
}
