package obfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Everything written while the handshake is being finished must arrive, in order.
func TestTLS12TicketWriteDuringHandshake(t *testing.T) {
	const writes = 200
	for round := 0; round < 20; round++ {
		client, server := net.Pipe()
		conn := newTLS12Ticket(&Base{Host: "example.com", Key: []byte("0123456789abcdef")}).StreamConn(client).(*tls12TicketConn)

		var got []byte
		done := make(chan error, 1)
		go func() {
			done <- func() error {
				record := func() (byte, []byte, error) {
					var head [5]byte
					if _, err := io.ReadFull(server, head[:]); err != nil {
						return 0, nil, err
					}
					body := make([]byte, binary.BigEndian.Uint16(head[3:]))
					_, err := io.ReadFull(server, body)
					return head[0], body, err
				}
				if _, _, err := record(); err != nil { // client hello
					return err
				}
				hello := make([]byte, 100)
				copy(hello[33:], conn.hmacSHA1(hello[11:33])[:10])
				copy(hello[90:], conn.hmacSHA1(hello[:90])[:10])
				if _, err := server.Write(hello); err != nil {
					return err
				}
				for len(got) < writes*2 {
					kind, body, err := record()
					if err != nil {
						return err
					}
					if kind == 0x17 {
						got = append(got, body...)
					}
				}
				return nil
			}()
		}()

		var want []byte
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = conn.Read(make([]byte, 100))
		}()
		for i := 0; i < writes; i++ {
			b := []byte{byte(i), byte(i >> 8)}
			want = append(want, b...)
			_, err := conn.Write(b)
			require.NoError(t, err)
		}
		wg.Wait()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("data written during the handshake got lost")
		}
		require.True(t, bytes.Equal(want, got))
		_ = client.Close()
		_ = server.Close()
	}
}
