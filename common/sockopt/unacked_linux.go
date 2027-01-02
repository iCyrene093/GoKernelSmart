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
	if info.Unacked > 0 && info.Retransmits >= minRetransmits {
		// Each data of the peer comes with an acknowledgement as well, maybe of nothing new.
		// So the time of the last one tells nothing when only the other direction works. But
		// the timeout doubled with each retransmission, and is as long as all before together.
		timeout := time.Duration(info.Rto) * time.Microsecond
		first := timeout
		for i := uint8(0); i < info.Retransmits && first > 0; i++ {
			first /= 2
		}
		return timeout - first + time.Duration(info.Last_data_sent)*time.Millisecond
	}
	// When not even this system lets the data out, it probes instead. A peer without room for
	// more answers that.
	if info.Probes >= minRetransmits {
		return time.Duration(info.Last_ack_recv) * time.Millisecond
	}
	return 0
}
