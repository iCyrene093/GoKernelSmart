package loopback

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"

	"github.com/metacubex/mihomo/common/callback"
	"github.com/metacubex/mihomo/common/xsync"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/features"

	"golang.org/x/exp/slices"
)

var disableLoopBackDetector, _ = strconv.ParseBool(os.Getenv("DISABLE_LOOPBACK_DETECTOR"))

func init() {
	if features.CMFA {
		disableLoopBackDetector = true
	}
}

var ErrReject = errors.New("reject loopback connection")

type Detector struct {
	connMap       xsync.Map[netip.AddrPort, []netip.AddrPort] // the peers of the connections from an address
	packetConnMap xsync.Map[uint16, struct{}]
}

func NewDetector() *Detector {
	if disableLoopBackDetector {
		return nil
	}
	return &Detector{}
}

func (l *Detector) NewConn(conn C.Conn) C.Conn {
	if l == nil {
		return conn
	}
	connAddr := addrPortOf(conn.LocalAddr())
	if !connAddr.IsValid() {
		return conn
	}
	remote := withoutZone(addrPortOf(conn.RemoteAddr()))
	l.connMap.Compute(connAddr, func(remotes []netip.AddrPort, _ bool) ([]netip.AddrPort, xsync.ComputeOp) {
		return append(slices.Clone(remotes), remote), xsync.UpdateOp
	})
	return callback.NewCloseCallbackConn(conn, func() {
		l.connMap.Compute(connAddr, func(remotes []netip.AddrPort, _ bool) ([]netip.AddrPort, xsync.ComputeOp) {
			i := slices.Index(remotes, remote)
			if i < 0 || len(remotes) == 1 {
				return nil, xsync.DeleteOp
			}
			return slices.Delete(slices.Clone(remotes), i, i+1), xsync.UpdateOp
		})
	})
}

func addrPortOf(addr net.Addr) netip.AddrPort {
	metadata := C.Metadata{}
	if addr == nil || metadata.SetRemoteAddr(addr) != nil {
		return netip.AddrPort{}
	}
	return metadata.AddrPort()
}

func withoutZone(addr netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(addr.Addr().WithZone(""), addr.Port())
}

func (l *Detector) NewPacketConn(conn C.PacketConn) C.PacketConn {
	if l == nil {
		return conn
	}
	metadata := C.Metadata{}
	if metadata.SetRemoteAddr(conn.LocalAddr()) != nil {
		return conn
	}
	connAddr := metadata.AddrPort()
	if !connAddr.IsValid() {
		return conn
	}
	port := connAddr.Port()
	l.packetConnMap.Store(port, struct{}{})
	return callback.NewCloseCallbackPacketConn(conn, func() {
		l.packetConnMap.Delete(port)
	})
}

func (l *Detector) CheckConn(metadata *C.Metadata) error {
	if l == nil {
		return nil
	}
	connAddr := metadata.SourceAddrPort()
	if !connAddr.IsValid() {
		return nil
	}
	if remotes, _ := l.connMap.Load(connAddr); slices.ContainsFunc(remotes, func(remote netip.AddrPort) bool {
		return mayArriveAs(remote, metadata)
	}) {
		return fmt.Errorf("%w to: %s", ErrReject, metadata.RemoteAddress())
	}
	return nil
}

// mayArriveAs tells whether an inbound connection can be the one that was dialed to remote from
// the address it comes from. The system uses a local port for several connections as long as their
// peers differ. So where the applications of this machine are redirected to the kernel, they
// often come from the address of a dialed connection and it isn't a loop.
func mayArriveAs(remote netip.AddrPort, metadata *C.Metadata) bool {
	if !remote.IsValid() {
		return true
	}
	// The listener's address, if the connection was dialed to that.
	if remote == withoutZone(netip.AddrPortFrom(metadata.InIP, metadata.InPort)) {
		return true
	}
	switch metadata.Type {
	case C.HTTP:
		// A request without a proxy in mind also works there, and the listener may have been
		// put into its way by a rule of the system. Only the port is sure to be still the same.
		return remote.Port() == metadata.DstPort
	case C.REDIR, C.TPROXY, C.TUN, C.TUNNEL:
		// The destination before it was replaced by a sniffed name or an address of it.
		dst := addrPortOf(metadata.RawDstAddr)
		return !dst.IsValid() || remote == withoutZone(dst)
	}
	return false // others only understand their own protocol
}

func (l *Detector) CheckPacketConn(metadata *C.Metadata) error {
	if l == nil {
		return nil
	}
	connAddr := metadata.SourceAddrPort()
	if !connAddr.IsValid() {
		return nil
	}

	isLocalIp, err := iface.IsLocalIp(connAddr.Addr())
	if err != nil {
		isLocalIp = true // not allowed to list the interfaces, as on Android: the port decides
	}
	if !isLocalIp && !connAddr.Addr().IsLoopback() {
		return nil
	}

	if _, ok := l.packetConnMap.Load(connAddr.Port()); ok {
		return fmt.Errorf("%w to: %s", ErrReject, metadata.RemoteAddress())
	}
	return nil
}
