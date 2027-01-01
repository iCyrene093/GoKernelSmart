package webrtcobfs

import (
	"bytes"
	"net"
	"sync"
	"testing"
	"time"
)

// Every packet arrives twice, and late ones of an earlier handshake come first.
func TestDTLSLiteRepeatedPackets(t *testing.T) {
	const addr = "127.0.0.1:40000"
	srv := newDTLSLiteServer([32]byte{})

	run := func(stray [][]byte) (seen [][]byte) {
		t.Helper()
		cli := newDTLSLiteClient()
		c2s := [][]byte{cli.start()}
		for step := 0; step < 10 && !cli.done; step++ {
			var s2c [][]byte
			for _, pkt := range c2s {
				for i := 0; i < 2; i++ {
					replies, err := srv.handle(addr, pkt)
					if err != nil {
						t.Fatalf("step %d: server: %v", step, err)
					}
					s2c = append(s2c, replies...)
				}
			}
			c2s = nil
			s2c, stray = append(append([][]byte(nil), stray...), s2c...), nil
			for _, pkt := range s2c {
				seen = append(seen, pkt)
				replies, _ := cli.handle(pkt)
				c2s = append(c2s, replies...)
			}
		}
		if !cli.done || !srv.done {
			t.Fatalf("handshake incomplete: client %v, server %v", cli.done, srv.done)
		}

		var media rtpState
		media.init()
		var wire, dec [2048]byte
		msg := []byte("ping")
		n := wrapRTP(wire[:], msg, &media, time.Now(), true, false, nil, cli.keys.tx)
		n, ok := unwrapRTP(dec[:], wire[:n], srv.keys.rx, &media.fragReasm, time.Now().UnixNano())
		if !ok || !bytes.Equal(dec[:n], msg) {
			t.Fatal("client and server have different keys")
		}
		return seen
	}

	run(run(nil))
}

// delayingPacketConn is a server conn behind a long path.
type delayingPacketConn struct {
	net.PacketConn
	delay time.Duration
	wg    sync.WaitGroup
}

func (c *delayingPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	p = append([]byte(nil), p...)
	c.wg.Add(1)
	time.AfterFunc(c.delay, func() {
		defer c.wg.Done()
		_, _ = c.PacketConn.WriteTo(p, addr)
	})
	return len(p), nil
}

func TestHandshakeWithLongRoundTrip(t *testing.T) {
	secret := DeriveSTUNSecret("long round trip")
	srvRaw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	delaying := &delayingPacketConn{PacketConn: srvRaw, delay: 700 * time.Millisecond}
	srv := WrapServerPacketConnWithConfig(delaying, ServerConfig{Strict: true, STUNSecrets: []string{secret}})
	defer delaying.wg.Wait()
	defer srv.Close()
	received := make(chan string, 1)
	go func() {
		buf := make([]byte, 2048)
		if n, _, err := srv.ReadFrom(buf); err == nil {
			received <- string(buf[:n])
		}
	}()

	cliRaw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cli := WrapClientPacketConnWithConfig(cliRaw, ClientConfig{STUNSecret: secret})
	defer cli.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			if _, _, err := cli.ReadFrom(buf); err != nil {
				return
			}
		}
	}()

	if _, err := cli.WriteTo([]byte("hello"), srvRaw.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if got != "hello" {
			t.Fatalf("got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("nothing arrived")
	}
}
