package sockopt

import (
	"time"

	"golang.org/x/sys/unix"
)

// minRetransmits is more than what some lost packets on a working path take.
const minRetransmits = 3

func unacknowledged(fd uintptr) time.Duration {
	info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
	if err != nil {
		return 0
	}
	// When not even this system lets the data out, it probes instead. A peer without room for
	// more answers that.
	if info.Unacked > 0 && info.Retransmits >= minRetransmits || info.Probes >= minRetransmits {
		return time.Duration(info.Last_ack_recv) * time.Millisecond
	}
	return 0
}
