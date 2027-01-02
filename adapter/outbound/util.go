package outbound

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"strconv"
	"strings"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/socks5"
)

func serializesSocksAddr(metadata *C.Metadata) []byte {
	var buf [][]byte
	addrType := metadata.AddrType()
	p := uint(metadata.DstPort)
	port := []byte{uint8(p >> 8), uint8(p & 0xff)}
	switch addrType {
	case C.AtypDomainName:
		lenM := uint8(len(metadata.Host))
		host := []byte(metadata.Host)
		buf = [][]byte{{socks5.AtypDomainName, lenM}, host, port}
	case C.AtypIPv4:
		host := metadata.DstIP.AsSlice()
		buf = [][]byte{{socks5.AtypIPv4}, host, port}
	case C.AtypIPv6:
		host := metadata.DstIP.AsSlice()
		buf = [][]byte{{socks5.AtypIPv6}, host, port}
	}
	return bytes.Join(buf, nil)
}

func resolveIPWithResolver(ctx context.Context, host string, prefer C.DNSPrefer, r resolver.Resolver) (netip.Addr, error) {
	switch prefer {
	case C.IPv4Only:
		return resolver.ResolveIPv4WithResolver(ctx, host, r)
	case C.IPv6Only:
		return resolver.ResolveIPv6WithResolver(ctx, host, r)
	case C.IPv6Prefer:
		return resolver.ResolveIPPrefer6WithResolver(ctx, host, r)
	default:
		return resolver.ResolveIPWithResolver(ctx, host, r)
	}
}

func resolveUDPAddr(ctx context.Context, network, address string, prefer C.DNSPrefer) (*net.UDPAddr, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}

	ip, err := resolveIPWithResolver(ctx, host, prefer, resolver.ProxyServerHostResolver)

	if err != nil {
		return nil, err
	}

	ip, port = resolver.LookupIP4P(ip, port)

	var uint16Port uint16
	if port, err := strconv.ParseUint(port, 10, 16); err == nil {
		uint16Port = uint16(port)
	} else {
		return nil, err
	}
	// our resolver always unmap before return, so unneeded unmap at here
	// which is different with net.ResolveUDPAddr maybe return 4in6 address
	// 4in6 addresses can cause some strange effects on sing-based code
	return net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, uint16Port)), nil
}

// watchAnswers is for a socket to one server. When the server has several addresses, others
// are preferred for a while if this one doesn't answer.
func watchAnswers(ip netip.Addr) *N.AnswerWatch {
	return N.NewAnswerWatch(func(answers bool) { resolver.NoteAnswer(ip, answers) })
}

// serverPacketConn is for a socket of d to one server, and a protocol that sends lost packets
// again itself.
func serverPacketConn(d C.Dialer, pc net.PacketConn, server netip.Addr) net.PacketConn {
	watch := watchAnswers(server)
	if d, ok := d.(interface{ InterfaceTo(netip.Addr) string }); ok {
		if name := d.InterfaceTo(server); name != "" {
			watch.OnClose(iface.WatchSocket(iface.Link{Name: name, Is4: server.Unmap().Is4()}, pc))
		}
	}
	return N.NewAnswerPacketConn(N.NewLenientPacketConn(pc), watch)
}

// serverDialer is for a library that resolves the server itself and connects to a single
// address, even when that one doesn't answer and the server has more of them.
type serverDialer struct {
	C.Dialer
	server string
}

func newServerDialer(dialer C.Dialer, server, dialerProxy string) C.Dialer {
	if _, err := netip.ParseAddr(server); err == nil || dialerProxy != "" {
		return dialer
	}
	return serverDialer{Dialer: dialer, server: server}
}

func (d serverDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if _, port, err := net.SplitHostPort(address); err == nil && strings.HasPrefix(network, "tcp") {
		address = net.JoinHostPort(d.server, port)
	}
	return d.Dialer.DialContext(ctx, network, address)
}

func safeConnClose(c net.Conn, err error) {
	if err != nil && c != nil {
		_ = c.Close()
	}
}
