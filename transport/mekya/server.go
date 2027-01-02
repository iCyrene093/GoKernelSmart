package mekya

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/transport/mkcp"

	"github.com/metacubex/http"
)

// sessionTimeout is how long a session lives without a request. A client polls all the
// time, usually with several requests in flight, and mkcp gives up after 30s.
const sessionTimeout = time.Minute

type Listener struct {
	outer      net.Listener
	packetConn *wrappedPacketConn
	mkcp       *mkcp.Listener
	server     *http.Server
	done       chan struct{}
	once       sync.Once
}

func Listen(ctx context.Context, ln net.Listener, cfg Config) (*Listener, error) {
	packetConn := newWrappedPacketConn(ctx, ln.Addr())
	handler := newServer(ctx, cfg, packetConn)
	mkcpListener, err := mkcp.Listen(ctx, packetConn, cfg.KCP)
	if err != nil {
		return nil, err
	}

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Handler:           handler,
		Protocols:         protocols,
		ReadHeaderTimeout: 240 * time.Second,
		ReadTimeout:       240 * time.Second,
		WriteTimeout:      240 * time.Second,
		IdleTimeout:       240 * time.Second,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			N.LimitUnsent(conn)
			return ctx
		},
	}
	l := &Listener{
		outer:      ln,
		packetConn: packetConn,
		mkcp:       mkcpListener,
		server:     server,
		done:       make(chan struct{}),
	}
	go func() {
		defer close(l.done)
		err := server.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			_ = mkcpListener.Close()
			_ = packetConn.Close()
		}
	}()
	go func() {
		select {
		case <-ctx.Done():
			_ = l.Close()
		case <-l.done:
		}
	}()
	go func() {
		ticker := time.NewTicker(sessionTimeout / 4)
		defer ticker.Stop()
		for {
			select {
			case now := <-ticker.C:
				handler.closeIdleSessions(now)
			case <-l.done:
				return
			}
		}
	}()
	return l, nil
}

func (l *Listener) Accept() (net.Conn, error) {
	return l.mkcp.Accept()
}

func (l *Listener) Close() error {
	var err error
	l.once.Do(func() {
		err = errors.Join(l.server.Close(), l.mkcp.Close(), l.packetConn.Close(), l.outer.Close())
		<-l.done
	})
	return err
}

func (l *Listener) Addr() net.Addr {
	return l.outer.Addr()
}

type server struct {
	ctx        context.Context
	cfg        Config
	packetConn *wrappedPacketConn
	sessions   sync.Map
}

func newServer(ctx context.Context, cfg Config, packetConn *wrappedPacketConn) *server {
	return &server{ctx: ctx, cfg: cfg, packetConn: packetConn}
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sessionID, err := base64.RawURLEncoding.DecodeString(r.Header.Get("X-Session-ID"))
	if err != nil {
		http.Error(w, "invalid session id", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	session, err := s.getSession(r.Context(), sessionID, parseRemoteAddr(r.RemoteAddr))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	session.beginRequest()
	defer session.endRequest()
	if err := session.ingest(body); err != nil && session.ctx.Err() == nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusOK)
	session.writeResponse(r.Context(), w)
}

func (s *server) getSession(_ context.Context, sessionID []byte, remoteAddr *net.TCPAddr) (*serverSession, error) {
	key := string(sessionID)
	if session, ok := s.sessions.Load(key); ok {
		return session.(*serverSession), nil
	}
	sessionCtx, cancel := context.WithCancel(s.ctx)
	session := &serverSession{
		ctx:                            sessionCtx,
		cancel:                         cancel,
		sessionID:                      append([]byte(nil), sessionID...),
		remoteAddr:                     remoteAddr,
		server:                         s,
		queueReady:                     make(chan struct{}, 1),
		queueLimit:                     s.cfg.packetWritingBuffer(),
		lastRequest:                    time.Now(),
		readerChan:                     make(chan []byte, 256),
		maxWriteSize:                   s.cfg.MaxWriteSize,
		maxWriteDuration:               s.cfg.maxWriteDuration(),
		maxSimultaneousWriteConnection: s.cfg.maxSimultaneousWriteConnection(),
	}
	actual, loaded := s.sessions.LoadOrStore(key, session)
	if loaded {
		cancel()
		return actual.(*serverSession), nil
	}
	if err := s.packetConn.addSession(session); err != nil {
		cancel()
		s.sessions.Delete(key)
		return nil, err
	}
	return session, nil
}

func (s *server) closeIdleSessions(now time.Time) {
	s.sessions.Range(func(_, value any) bool {
		if session := value.(*serverSession); session.idleSince(now) >= sessionTimeout {
			_ = session.Close()
			s.removeSession(session.sessionID)
		}
		return true
	})
}

func (s *server) removeSession(sessionID []byte) {
	s.sessions.Delete(string(sessionID))
}

func parseRemoteAddr(addr string) *net.TCPAddr {
	if tcpAddr, err := net.ResolveTCPAddr("tcp", addr); err == nil {
		return tcpAddr
	}
	return &net.TCPAddr{}
}

type serverSession struct {
	ctx                            context.Context
	cancel                         context.CancelFunc
	sessionID                      []byte
	remoteAddr                     *net.TCPAddr
	server                         *server
	queueMu                        sync.Mutex
	queue                          [][]byte      // for the client, not allocated up front: the limit is large
	queueReady                     chan struct{} // holds a token while queue isn't empty
	queueLimit                     int
	last                           []byte // packet that was written
	readerChan                     chan []byte
	maxWriteSize                   int
	maxWriteDuration               time.Duration
	maxSimultaneousWriteConnection int
	writingMu                      sync.Mutex
	writingConns                   []*writingConnection
	requestMu                      sync.Mutex
	requests                       int // in flight
	lastRequest                    time.Time
}

func (s *serverSession) beginRequest() {
	s.requestMu.Lock()
	s.requests++
	s.requestMu.Unlock()
}

func (s *serverSession) endRequest() {
	s.requestMu.Lock()
	s.requests--
	s.lastRequest = time.Now()
	s.requestMu.Unlock()
}

func (s *serverSession) idleSince(now time.Time) time.Duration {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if s.requests > 0 {
		return 0
	}
	return now.Sub(s.lastRequest)
}

// enqueue drops the packet when the queue is full, as a network would.
func (s *serverSession) enqueue(packet []byte) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.last = packet
	if len(s.queue) < s.queueLimit || len(s.queue) == 0 {
		s.queue = append(s.queue, packet)
		s.signalQueueLocked()
	}
}

// dequeue is for after a receive from queueReady.
func (s *serverSession) dequeue() []byte {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if len(s.queue) == 0 {
		return nil
	}
	packet := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	if len(s.queue) > 0 {
		s.signalQueueLocked()
	} else {
		s.queue = nil
	}
	return packet
}

// dropQueue returns the last packet that was written.
func (s *serverSession) dropQueue() []byte {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.queue = nil
	return s.last
}

func (s *serverSession) signalQueueLocked() {
	select {
	case s.queueReady <- struct{}{}:
	default:
	}
}

func (s *serverSession) ingest(body []byte) error {
	reader := bytes.NewReader(body)
	for reader.Len() > 0 {
		packet, err := readPacketBundle(reader)
		if err != nil {
			return err
		}
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case s.readerChan <- packet:
		}
	}
	return nil
}

type writingConnection struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *serverSession) beginWritingConnection(ctx context.Context) (*writingConnection, context.Context) {
	writeCtx, cancel := context.WithCancel(ctx)
	conn := &writingConnection{ctx: writeCtx, cancel: cancel}

	var stale []*writingConnection
	s.writingMu.Lock()
	s.writingConns = append(s.writingConns, conn)
	if s.maxSimultaneousWriteConnection > 0 {
		for len(s.writingConns) > s.maxSimultaneousWriteConnection {
			old := s.writingConns[0]
			s.writingConns[0] = nil
			s.writingConns = s.writingConns[1:]
			stale = append(stale, old)
		}
	}
	s.writingMu.Unlock()

	for _, old := range stale {
		old.cancel()
	}
	return conn, writeCtx
}

func (s *serverSession) finishWritingConnection(conn *writingConnection) {
	conn.cancel()

	s.writingMu.Lock()
	for i, item := range s.writingConns {
		if item == conn {
			copy(s.writingConns[i:], s.writingConns[i+1:])
			s.writingConns[len(s.writingConns)-1] = nil
			s.writingConns = s.writingConns[:len(s.writingConns)-1]
			break
		}
	}
	s.writingMu.Unlock()
}

func (s *serverSession) writeResponse(ctx context.Context, w http.ResponseWriter) {
	writeConn, writeCtx := s.beginWritingConnection(ctx)
	defer s.finishWritingConnection(writeConn)

	flusher, _ := w.(http.Flusher)
	timer := time.NewTimer(s.maxWriteDuration)
	defer timer.Stop()
	bytesSent := 0
	for {
		select {
		case <-writeCtx.Done():
			return
		case <-s.ctx.Done():
			// The last packet of mkcp says that the connection ended. On a slow path it may
			// be behind thousands of others. A client that only got those would never end it.
			if packet := s.dropQueue(); packet != nil {
				_ = writePacketBundle(w, packet)
			}
			return
		case <-s.queueReady:
			if s.ctx.Err() != nil {
				continue
			}
			packet := s.dequeue()
			if packet == nil {
				continue
			}
			if err := writePacketBundle(w, packet); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			bytesSent += packetBundleOverhead + len(packet)
			if s.maxWriteSize > 0 && bytesSent >= s.maxWriteSize {
				return
			}
		case <-timer.C:
			return
		}
	}
}

func (s *serverSession) Read(p []byte) (int, error) {
	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	case packet := <-s.readerChan:
		return copy(p, packet), nil
	}
}

func (s *serverSession) Write(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	s.enqueue(append([]byte(nil), p...))
	return len(p), nil
}

// Close leaves the session known to the server until it is idle, so that the last polls
// of the client don't start a new one.
func (s *serverSession) Close() error {
	s.server.packetConn.removeSession(s)
	s.cancel()
	return nil
}

func (s *serverSession) Network() string {
	if s.remoteAddr == nil {
		return ""
	}
	return s.remoteAddr.Network()
}

func (s *serverSession) String() string {
	if s.remoteAddr == nil {
		return ""
	}
	return s.remoteAddr.String()
}

var _ net.Listener = (*Listener)(nil)
var _ net.Addr = (*serverSession)(nil)
var _ io.ReadWriteCloser = (*serverSession)(nil)
