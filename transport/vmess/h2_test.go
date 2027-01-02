package vmess

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

// A UDP session reads before it writes, or at the same time. Both have to use one stream.
func TestH2ConnReadBeforeWrite(t *testing.T) {
	var requests atomic.Int32
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		b := make([]byte, 5)
		for {
			if _, err := io.ReadFull(r.Body, b); err != nil {
				return
			}
			_, _ = w.Write(b)
			_ = http.NewResponseController(w).Flush()
		}
	})}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go server.Serve(listener)
	defer server.Close()

	for i := 0; i < 20; i++ {
		requests.Store(0)
		raw, err := net.Dial("tcp", listener.Addr().String())
		require.NoError(t, err)
		conn, err := StreamH2Conn(context.Background(), raw, &H2Config{Hosts: []string{"example.com"}, Path: "/"})
		require.NoError(t, err)

		got := make(chan string, 1)
		go func() {
			b := make([]byte, 10)
			n, _ := io.ReadFull(conn, b)
			got <- string(b[:n])
		}()
		time.Sleep(time.Duration(i%4) * 100 * time.Microsecond)
		for _, s := range []string{"hello", "world"} {
			_, err = conn.Write([]byte(s))
			require.NoError(t, err)
		}
		select {
		case s := <-got:
			require.Equal(t, "helloworld", s)
		case <-time.After(5 * time.Second):
			t.Fatal("no answer")
		}
		require.EqualValues(t, 1, requests.Load())
		require.NoError(t, conn.Close())
	}
}
