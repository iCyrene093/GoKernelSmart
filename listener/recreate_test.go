package listener

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// A UDP port in use must not take the TCP side down with it.
func TestRecreateWithoutUDP(t *testing.T) {
	for name, create := range map[string]func(port int){
		"socks": func(port int) { ReCreateSocks(port, nil) },
		"mixed": func(port int) { ReCreateMixed(port, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			oldAllow, oldBind := allowLan, bindAddress
			allowLan, bindAddress = true, "127.0.0.1"
			defer func() { allowLan, bindAddress = oldAllow, oldBind }()

			occupied, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer occupied.Close()
			port := occupied.LocalAddr().(*net.UDPAddr).Port
			probe, err := net.Listen("tcp", occupied.LocalAddr().String())
			if err != nil {
				t.Skip("the TCP port is in use")
			}
			_ = probe.Close()

			create(port)
			defer create(0)
			dial := func() {
				conn, err := net.Dial("tcp", occupied.LocalAddr().String())
				require.NoError(t, err)
				_ = conn.Close()
			}
			dial()

			_ = occupied.Close()
			create(port) // now both, without an error for the TCP port already in use
			dial()
			_, err = net.ListenPacket("udp", occupied.LocalAddr().String())
			require.Error(t, err)
		})
	}
}
