package packet

import (
	"bytes"
	"errors"

	"golang.org/x/sys/unix"
)

// withoutInterface returns oob without the interface to send by, or nil if it has none or
// that isn't what went wrong.
func withoutInterface(oob []byte, err error) []byte {
	if len(oob) == 0 || !isOutage(err) && !errors.Is(err, unix.ENODEV) {
		return nil
	}
	oob = bytes.Clone(oob)
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return nil
	}
	for _, m := range messages {
		var index []byte // in oob
		switch {
		case m.Header.Level == unix.IPPROTO_IP && m.Header.Type == unix.IP_PKTINFO && len(m.Data) >= unix.SizeofInet4Pktinfo:
			index = m.Data[:4]
		case m.Header.Level == unix.IPPROTO_IPV6 && m.Header.Type == unix.IPV6_PKTINFO && len(m.Data) >= unix.SizeofInet6Pktinfo:
			index = m.Data[16:20]
		default:
			continue
		}
		if !bytes.Equal(index, make([]byte, 4)) {
			copy(index, make([]byte, 4))
			return oob
		}
	}
	return nil
}
