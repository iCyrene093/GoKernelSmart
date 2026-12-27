package snell

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/metacubex/mihomo/transport/socks5"
)

func TestWritePacketLongHost(t *testing.T) {
	host := strings.Repeat("a", 252)
	addr := append(append(socks5.Addr{socks5.AtypDomainName, byte(len(host))}, host...), 0, 80)
	var buf bytes.Buffer
	_, err := WritePacket(&buf, addr, []byte("data"))
	require.NoError(t, err)
	require.Equal(t, append(append([]byte{CommondUDPForward}, addr[1:]...), "data"...), buf.Bytes())
}
