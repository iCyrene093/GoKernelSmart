package dns

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/sockopt"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
)

var (
	serverMu sync.Mutex // for address, server and its fields
	address  string
	server   = &Server{}

	dnsDefaultTTL uint32 = 600
)

// listenRetryDelays are the waits before trying to listen again, the last one repeats. The
// address may only appear later, at boot for example, which ends the wait, or another DNS
// server still has the port. Nobody could resolve anything until the next reload otherwise.
var listenRetryDelays = []time.Duration{5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute}

type Server struct {
	service   atomic.TypedValue[resolver.Service]
	tcpServer *D.Server
	udpServer *D.Server
	failed    bool // couldn't listen, so the next reload has to try again
}

type serverHandler struct {
	*Server
	isUDP bool
}

// ServeDNS implement D.Handler ServeDNS
func (s serverHandler) ServeDNS(w D.ResponseWriter, r *D.Msg) {
	msg, err := s.service.Load().ServeMsg(context.Background(), r)
	if err != nil {
		m := new(D.Msg)
		m.SetRcode(r, D.RcodeServerFailure)
		// does not matter if this write fails
		w.WriteMsg(m)
		return
	}
	if s.isUDP {
		// RFC 6891: fit the reply into the client's advertised buffer size,
		// setting the TC bit if records must be dropped; 512 when no OPT present
		msg.Truncate(resolver.RequestUDPSize(r))
	}
	msg.Compress = true
	w.WriteMsg(msg)
}

func (s *Server) UDPHandler() D.Handler {
	return serverHandler{Server: s, isUDP: true}
}

func (s *Server) TCPHandler() D.Handler {
	return serverHandler{Server: s, isUDP: false}
}

func (s *Server) SetService(service resolver.Service) {
	s.service.Store(service)
}

// udpReadSize is larger than any sane query. A longer one is an error for the
// read on Windows.
const udpReadSize = 4096

// udpReader keeps the server going when a read fails. D.Server otherwise stops
// at the first error that isn't temporary and closes the socket, after which
// nothing answers until the listener is created again.
type udpReader struct {
	D.PacketConnReader
}

func newUDPReader(r D.Reader) D.Reader {
	if pr, ok := r.(D.PacketConnReader); ok {
		return udpReader{pr}
	}
	return r
}

func (r udpReader) ReadUDP(conn *net.UDPConn, timeout time.Duration) ([]byte, *D.SessionUDP, error) {
	m, s, err := r.PacketConnReader.ReadUDP(conn, timeout)
	return m, s, recoverableReadError(err)
}

func (r udpReader) ReadPacketConn(conn net.PacketConn, timeout time.Duration) ([]byte, net.Addr, error) {
	m, addr, err := r.PacketConnReader.ReadPacketConn(conn, timeout)
	return m, addr, recoverableReadError(err)
}

type temporaryError struct{ error }

func (temporaryError) Timeout() bool   { return false }
func (temporaryError) Temporary() bool { return true }

func recoverableReadError(err error) error {
	if err == nil || errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}
	log.Debugln("DNS server(UDP) read error: %s", err)
	time.Sleep(10 * time.Millisecond) // don't spin on an error that stays
	return temporaryError{err}
}

func (s *Server) close() {
	// Shutdown refuses a server whose goroutine is still about to start, and
	// leaves its socket open.
	if s.tcpServer != nil && s.tcpServer.Shutdown() != nil {
		_ = s.tcpServer.Listener.Close()
	}
	if s.udpServer != nil && s.udpServer.Shutdown() != nil {
		_ = s.udpServer.PacketConn.Close()
	}
}

func ReCreateServer(addr string, lc C.InboundListenConfig, service resolver.Service) {
	serverMu.Lock()
	defer serverMu.Unlock()
	if addr == address && service != nil && !server.failed {
		server.SetService(service)
		return
	}

	server.close()
	server = &Server{}
	address = ""

	if addr == "" || lc == nil || service == nil {
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Errorln("Start DNS server error: %s", err.Error())
		}
	}()

	_, port, err := net.SplitHostPort(addr)
	if port == "0" || port == "" || err != nil {
		return
	}

	address = addr
	server = &Server{}
	server.SetService(service)
	server.listen(addr, lc, 0)
}

// listen opens what isn't open yet. It doesn't do that in the goroutines, or a reload that
// comes before they did can't close what they open.
func (s *Server) listen(addr string, lc C.InboundListenConfig, attempt int) {
	s.failed = false

	if s.udpServer == nil {
		p, err := lc.ListenPacket(context.Background(), "udp", addr)
		if err != nil {
			log.Errorln("Start DNS server(UDP) error: %s", err.Error())
			s.failed = true
		} else {
			if err := sockopt.UDPReuseaddr(p); err != nil {
				log.Warnln("Failed to Reuse UDP Address: %s", err)
			}

			log.Infoln("DNS server(UDP) listening at: %s", p.LocalAddr().String())
			s.udpServer = &D.Server{
				Addr:           addr,
				PacketConn:     p,
				Handler:        s.UDPHandler(),
				UDPSize:        udpReadSize,
				DecorateReader: newUDPReader,
			}
			go s.udpServer.ActivateAndServe()
		}
	}

	if s.tcpServer == nil {
		l, err := lc.Listen(context.Background(), "tcp", addr)
		if err != nil {
			log.Errorln("Start DNS server(TCP) error: %s", err.Error())
			s.failed = true
		} else {
			log.Infoln("DNS server(TCP) listening at: %s", l.Addr().String())
			s.tcpServer = &D.Server{Addr: addr, Listener: l, Handler: s.TCPHandler()}
			go s.tcpServer.ActivateAndServe()
		}
	}

	if !s.failed {
		return
	}
	if attempt >= len(listenRetryDelays) {
		attempt = len(listenRetryDelays) - 1
	}
	delay := listenRetryDelays[attempt]
	log.Warnln("Will try to start the DNS server again in %s", delay)
	iface.AfterChange(delay, func(changed bool) {
		serverMu.Lock()
		defer serverMu.Unlock()
		if server != s { // replaced since
			return
		}
		if changed { // a new IPv6 address can't be used at once
			attempt = -1
		}
		s.listen(addr, lc, attempt+1)
	})
}
