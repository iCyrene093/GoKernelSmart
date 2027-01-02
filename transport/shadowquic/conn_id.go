package shadowquic

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"net"

	"github.com/metacubex/jls-quic-go"
)

const (
	connIDRandomLen = 4
	connIDLen       = connIDRandomLen + 4
)

// connIDs makes the connection IDs of a server such that it can tell its own.
//
// As soon as a single packet with an unknown connection ID comes from a client, be it an
// old, a damaged or a forged one, JLS hands all later packets from its address to the
// camouflage server. A connection of the client would be dead from then on.
type connIDs struct{ key [32]byte }

func newConnIDs() (*connIDs, error) {
	ids := &connIDs{}
	_, err := rand.Read(ids.key[:])
	return ids, err
}

func (i *connIDs) tag(random []byte) []byte {
	mac := hmac.New(sha256.New, i.key[:])
	mac.Write(random)
	return mac.Sum(nil)[:connIDLen-connIDRandomLen]
}

func (i *connIDs) GenerateConnectionID() (quic.ConnectionID, error) {
	id := make([]byte, connIDRandomLen, connIDLen)
	if _, err := rand.Read(id); err != nil {
		return quic.ConnectionID{}, err
	}
	return quic.ConnectionIDFromBytes(append(id, i.tag(id)...)), nil
}

func (i *connIDs) ConnectionIDLen() int { return connIDLen }

// isOwn reports whether a packet belongs to a connection of this server.
func (i *connIDs) isOwn(packet []byte) bool {
	const longHeader = 0x80 // has the connection ID of the client at first
	if len(packet) <= connIDLen || packet[0]&longHeader != 0 {
		return false
	}
	id := packet[1 : 1+connIDLen]
	return hmac.Equal(id[connIDRandomLen:], i.tag(id[:connIDRandomLen]))
}

type packetDialer = func(ctx context.Context, network, address string) (net.PacketConn, net.Addr, error)

func (i *connIDs) wrapDialer(dial packetDialer) packetDialer {
	return func(ctx context.Context, network, address string) (net.PacketConn, net.Addr, error) {
		pc, addr, err := dial(ctx, network, address)
		if pc != nil {
			pc = &camouflageConn{PacketConn: pc, ids: i}
		}
		return pc, addr, err
	}
}

// camouflageConn goes to the camouflage server. Its end makes JLS handle the packets of the
// client itself again.
type camouflageConn struct {
	net.PacketConn
	ids *connIDs
}

func (c *camouflageConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.ids.isOwn(p) {
		_ = c.PacketConn.Close()
		return 0, net.ErrClosed
	}
	return c.PacketConn.WriteTo(p, addr)
}
