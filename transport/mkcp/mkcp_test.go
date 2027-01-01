package mkcp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRoundTrip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	ln, err := Listen(ctx, pc, Config{})
	require.NoError(t, err)
	defer ln.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		_, err = io.Copy(conn, conn)
		serverErr <- err
	}()

	raw, err := net.Dial("udp", ln.Addr().String())
	require.NoError(t, err)
	conn, err := Dial(ctx, raw, Config{})
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	payload := bytes.Repeat([]byte("x"), 64*1024)
	_, err = conn.Write(payload)
	require.NoError(t, err)
	got := make([]byte, len(payload))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestFullDuplex(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	ln, err := Listen(ctx, pc, Config{})
	require.NoError(t, err)
	defer ln.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
		payload := bytes.Repeat([]byte("s"), 128*1024)
		readErr := make(chan error, 1)
		go func() {
			got := make([]byte, 128*1024)
			_, err := io.ReadFull(conn, got)
			if err == nil {
				err = requirePayload(got, 'c')
			}
			readErr <- err
		}()
		_, err = conn.Write(payload)
		if err != nil {
			serverErr <- err
			return
		}
		serverErr <- <-readErr
	}()

	raw, err := net.Dial("udp", ln.Addr().String())
	require.NoError(t, err)
	conn, err := Dial(ctx, raw, Config{})
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	readErr := make(chan error, 1)
	go func() {
		got := make([]byte, 128*1024)
		_, err := io.ReadFull(conn, got)
		if err == nil {
			err = requirePayload(got, 's')
		}
		readErr <- err
	}()
	_, err = conn.Write(bytes.Repeat([]byte("c"), 128*1024))
	require.NoError(t, err)
	require.NoError(t, <-readErr)
	require.NoError(t, <-serverErr)
}

func TestRoundTripHeaders(t *testing.T) {
	for _, header := range []string{"srtp", "utp", "wechat-video", "dtls", "wireguard"} {
		t.Run(header, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			pc, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			ln, err := Listen(ctx, pc, Config{Header: header})
			require.NoError(t, err)
			defer ln.Close()

			serverErr := make(chan error, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					serverErr <- err
					return
				}
				defer conn.Close()
				require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
				_, err = io.Copy(conn, conn)
				serverErr <- err
			}()

			raw, err := net.Dial("udp", ln.Addr().String())
			require.NoError(t, err)
			conn, err := Dial(ctx, raw, Config{Header: header})
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

			payload := bytes.Repeat([]byte("h"), 32*1024)
			_, err = conn.Write(payload)
			require.NoError(t, err)
			got := make([]byte, len(payload))
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err)
			require.Equal(t, payload, got)
		})
	}
}

// TestServerRestart checks that the connections of a server that was restarted end.
func TestServerRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listen := func(addr string) *Listener {
		pc, err := net.ListenPacket("udp", addr)
		require.NoError(t, err)
		ln, err := Listen(ctx, pc, Config{})
		require.NoError(t, err)
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func() {
					defer conn.Close()
					_, _ = io.Copy(conn, conn)
				}()
			}
		}()
		return ln
	}
	ln := listen("127.0.0.1:0")
	addr := ln.Addr().String()
	raw, err := net.Dial("udp", addr)
	require.NoError(t, err)
	conn, err := Dial(ctx, raw, Config{})
	require.NoError(t, err)
	defer conn.Close()
	echo := func(conn net.Conn) {
		_, err := conn.Write([]byte("ping"))
		require.NoError(t, err)
		_, err = io.ReadFull(conn, make([]byte, 4))
		require.NoError(t, err)
	}
	echo(conn)
	time.Sleep(200 * time.Millisecond) // the acknowledgement of the answer
	require.NoError(t, ln.Close())
	ln = listen(addr)
	defer ln.Close()

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(15*time.Second)))
	_, err = conn.Write([]byte("ping"))
	require.NoError(t, err)
	_, err = conn.Read(make([]byte, 4))
	require.Equal(t, io.EOF, err)

	raw, err = net.Dial("udp", addr)
	require.NoError(t, err)
	conn, err = Dial(ctx, raw, Config{})
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	echo(conn)
}

type discardWriter struct{}

func (discardWriter) Write(b []byte) (int, error) { return len(b), nil }

// TestPeerRestart checks the same against a server that does not notice it by itself.
func TestPeerRestart(t *testing.T) {
	security, err := Config{}.security()
	require.NoError(t, err)
	conn := newConn(nil, nil, 1, packetWriter{security: security, writer: discardWriter{}}, nil, Config{})
	defer conn.terminate()
	state := func() connState {
		conn.mu.Lock()
		defer conn.mu.Unlock()
		return conn.state
	}
	ping := func(receivingNext uint32) {
		conn.Input([]segment{&cmdOnlySegment{conv: 1, cmd: commandPing, receivingNext: receivingNext}})
	}
	for i := 0; i < 3; i++ {
		_, err = conn.Write([]byte("x"))
		require.NoError(t, err)
	}
	ping(3)
	ping(1) // overtaken by the one before
	conn.mu.Lock()
	require.True(t, conn.peerBehind)
	conn.created = conn.created.Add(-6 * time.Second)
	conn.mu.Unlock()
	ping(3)
	require.Equal(t, stateActive, state())
	ping(0)
	require.Equal(t, stateActive, state())
	conn.mu.Lock()
	conn.created = conn.created.Add(-6 * time.Second)
	conn.mu.Unlock()
	ping(0)
	require.Equal(t, stateTerminating, state())
	_, err = conn.Read(make([]byte, 1))
	require.Equal(t, io.EOF, err)
}

func requirePayload(payload []byte, want byte) error {
	for i, got := range payload {
		if got != want {
			return fmt.Errorf("unexpected byte at %d: got %q, want %q", i, got, want)
		}
	}
	return nil
}
