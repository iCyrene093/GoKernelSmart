package net

import (
	"errors"
	"io"
	"syscall"

	"github.com/metacubex/sing/common/bufio"
	"github.com/metacubex/sing/common/network"
)

// copyStream is [bufio.Copy], except that a connection without data to forward doesn't keep the
// pipes that it forwards its data with (see spliceConn).
func copyStream(destination io.Writer, source io.Reader) (n int64, err error) {
	originSource := source
	var readCounters, writeCounters []network.CountFunc
	possibly := bufio.MaxCopyExtendedOnceTimes
	for {
		source, readCounters = network.UnwrapCountReader(source, readCounters)
		destination, writeCounters = network.UnwrapCountWriter(destination, writeCounters)
		if cachedSrc, isCached := source.(network.CachedReader); isCached {
			if cached := cachedSrc.ReadCached(); cached != nil {
				dataLen := int64(cached.Len())
				_, err = destination.Write(cached.Bytes())
				cached.Release()
				if err != nil {
					return
				}
				count(dataLen, readCounters, writeCounters)
				continue
			}
		}
		if (possibly != 0 && readerPossiblyReplaceable(source)) || writerPossiblyReplaceable(destination) {
			possibly--
			var once int64
			once, err = bufio.CopyExtendedOnce(destination, source, readCounters, writeCounters)
			n += once
			if err != nil {
				if n == once { // first time
					err = network.ReportHandshakeFailure(originSource, err)
				}
				if errors.Is(err, io.EOF) {
					err = nil
				}
				return
			}
			continue
		}
		break
	}
	srcSyscallConn, srcIsSyscall := source.(syscall.Conn)
	dstSyscallConn, dstIsSyscall := destination.(syscall.Conn)
	if srcIsSyscall && dstIsSyscall {
		handled, spliced, err := spliceConn(dstSyscallConn, srcSyscallConn, readCounters, writeCounters)
		n += spliced
		if handled {
			return n, err
		}
	}
	rest, err := bufio.CopyExtended(originSource, NewExtendedWriter(destination), NewExtendedReader(source), readCounters, writeCounters)
	return n + rest, err
}

func readerPossiblyReplaceable(reader io.Reader) bool {
	r, ok := reader.(network.ReaderPossiblyReplaceable)
	return ok && r.ReaderPossiblyReplaceable()
}

func writerPossiblyReplaceable(writer io.Writer) bool {
	w, ok := writer.(network.WriterPossiblyReplaceable)
	return ok && w.WriterPossiblyReplaceable()
}

func count(n int64, readCounters, writeCounters []network.CountFunc) {
	for _, counter := range readCounters {
		counter(n)
	}
	for _, counter := range writeCounters {
		counter(n)
	}
}
