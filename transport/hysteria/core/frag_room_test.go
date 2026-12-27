package core

import "testing"

func TestFragUDPMessageNoRoom(t *testing.T) {
	m := udpMessage{Host: "example.com", Data: make([]byte, 1000)}
	for _, size := range []int{0, m.HeaderSize(), m.HeaderSize() + 1} {
		if frags := fragUDPMessage(m, size); frags != nil {
			t.Fatalf("size %d: %d fragments", size, len(frags))
		}
	}
	if frags := fragUDPMessage(m, m.HeaderSize()+400); len(frags) != 3 {
		t.Fatalf("%d fragments", len(frags))
	}
}
