package mekya

import (
	"time"

	"github.com/metacubex/mihomo/transport/mkcp"
)

type Config struct {
	KCP                            mkcp.Config
	URL                            string
	H2PoolSize                     int
	MaxWriteDelay                  int
	MaxRequestSize                 int
	PollingIntervalInitial         int
	MaxWriteSize                   int
	MaxWriteDurationMs             int
	MaxSimultaneousWriteConnection int
	PacketWritingBuffer            int
}

func (c Config) pollingIntervalInitial() int {
	if c.PollingIntervalInitial <= 0 {
		return 200
	}
	return c.PollingIntervalInitial
}

// maxWriteDuration must not be zero: a response would end before it carries anything.
func (c Config) maxWriteDuration() time.Duration {
	if c.MaxWriteDurationMs <= 0 {
		return 5 * time.Second
	}
	return time.Duration(c.MaxWriteDurationMs) * time.Millisecond
}

// packetWritingBuffer must not be zero: nearly all packets for the client would be dropped.
func (c Config) packetWritingBuffer() int {
	if c.PacketWritingBuffer <= 0 {
		return 65536
	}
	return c.PacketWritingBuffer
}

// maxSimultaneousWriteConnection must not be unlimited: every packet of the client can be
// a request, each lasts for maxWriteDuration, and HTTP/2 allows 250 on a connection.
func (c Config) maxSimultaneousWriteConnection() int {
	if c.MaxSimultaneousWriteConnection <= 0 {
		return 128
	}
	return c.MaxSimultaneousWriteConnection
}
