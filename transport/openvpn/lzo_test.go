package openvpn

import (
	"bytes"
	"context"
	"crypto/rand"
	"testing"
	"time"
)

func TestLzo1xSafe(t *testing.T) {
	data := make([]byte, 1024)
	rand.Read(data)
	compressed, err := lzo1xCompressSafe(data)
	if err != nil {
		t.Fatal(err)
	}
	decompressed, err := lzo1xDecompressSafe(compressed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, decompressed) {
		t.Fatal("decompressed data is not equal to original")
	}
}

// A server with comp-lzo puts the header of it on pings too, and drops packets
// that come without: an idle client would lose its session.
func TestCompLZOPing(t *testing.T) {
	clientIO, serverIO := newMemoryPacketPair()
	client, err := newTestClient(&ClientConfig{Username: "u", Password: "p", CompLZO: CompLzoYes}, clientIO)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	// the same keys in both directions let one channel play the server
	keys := &KeyMaterial{
		SendCipherKey: make([]byte, 16),
		SendHMACKey:   make([]byte, maxHMACKeyLength),
		RecvCipherKey: make([]byte, 16),
		RecvHMACKey:   make([]byte, maxHMACKeyLength),
	}
	channel, err := NewDataChannel(keys, CipherAES128GCM, AuthSHA256, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	client.installDataChannel(channel)
	server, err := NewDataChannel(keys, CipherAES128GCM, AuthSHA256, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.WritePing(ctx); err != nil {
		t.Fatal(err)
	}
	packet, err := serverIO.ReadPacket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := server.Decrypt(packet)
	if err != nil {
		t.Fatal(err)
	}
	compressedPing := append([]byte{lzoCompressNone}, openVPNPingPacket...)
	if !bytes.Equal(plain, compressedPing) {
		t.Fatalf("ping = %x; want %x", plain, compressedPing)
	}

	// pings and packets that can't be decompressed are skipped
	ipPacket := []byte{0x45, 0, 0, 20}
	for _, plain := range [][]byte{
		compressedPing,
		{0x2a, 1, 2, 3},
		append([]byte{lzoCompressNone}, ipPacket...),
	} {
		packet, err := server.Encrypt(plain)
		if err != nil {
			t.Fatal(err)
		}
		if err := serverIO.WritePacket(ctx, packet); err != nil {
			t.Fatal(err)
		}
	}
	got, err := client.ReadIPPacket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ipPacket) {
		t.Fatalf("read %x; want %x", got, ipPacket)
	}
}
