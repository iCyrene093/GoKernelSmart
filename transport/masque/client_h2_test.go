package masque

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/metacubex/quic-go/quicvarint"
	"github.com/stretchr/testify/require"
)

func TestReceiveDatagramTooLarge(t *testing.T) {
	data := quicvarint.Append(quicvarint.Append(nil, h2DatagramCapsuleType), 1<<61)
	s := &h2DatagramStream{responseBody: io.NopCloser(bytes.NewReader(data))}
	_, err := s.ReceiveDatagram(context.Background())
	require.ErrorContains(t, err, "too large")
}
