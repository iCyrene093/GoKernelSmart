package hysteria2_realm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"sync"
	"time"
)

const (
	sessionTTL              = time.Minute
	takeoverDelay           = 3 * time.Second
	reaperInterval          = time.Second
	defaultRealmNamePattern = `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`
)

const (
	eventsBufferSize   = 16
	maxPendingAttempts = eventsBufferSize
)

type session struct {
	id        string
	realmID   string
	addresses []string
	expires   time.Time
	events    chan sessionEvent
	done      chan struct{}
	closed    bool
	clientIP  string
	pending   map[string]chan punchResponsePayload

	stream     chan struct{} // the open event stream, closed when another replaces it
	streamLeft time.Time     // since when none is open
}

type sessionEvent struct {
	kind string
	data any
}

type punchResponsePayload struct {
	addresses []string
}

type serverConfig struct {
	realmToken     string
	maxRealms      int
	maxRealmsPerIP int
	proxyHeader    string
	realmIDPattern *regexp.Regexp
}

type server struct {
	mu             sync.Mutex
	realms         map[string]*session // realmID -> session
	sessions       map[string]*session // sessionID -> session
	ipCounts       map[string]int      // clientIP -> realm count
	realmToken     string
	maxRealms      int
	maxRealmsPerIP int
	proxyHeader    string
	realmIDPattern *regexp.Regexp
}

func newServer(cfg serverConfig) *server {
	pat := cfg.realmIDPattern
	if pat == nil {
		pat = regexp.MustCompile(defaultRealmNamePattern)
	}
	return &server{
		realms:         make(map[string]*session),
		sessions:       make(map[string]*session),
		ipCounts:       make(map[string]int),
		realmToken:     cfg.realmToken,
		maxRealms:      cfg.maxRealms,
		maxRealmsPerIP: cfg.maxRealmsPerIP,
		proxyHeader:    cfg.proxyHeader,
		realmIDPattern: pat,
	}
}

func randToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (s *server) getSessionByToken(token string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[token]
	if sess == nil || sess.closed || time.Now().After(sess.expires) {
		return nil
	}
	return sess
}

// openStream makes the caller the only receiver of the session's events. An earlier
// stream, which would take a part of them, may lead to a connection that is dead.
func (s *server) openStream(sess *session) (replaced chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.stream != nil {
		close(sess.stream)
	}
	sess.stream = make(chan struct{})
	return sess.stream
}

func (s *server) leaveStream(sess *session, stream chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.stream == stream {
		sess.stream = nil
		sess.streamLeft = time.Now()
	}
}

// abandonedLocked tells whether the hysteria2 server of a session is gone, so that
// its successor needn't wait until the session expires. It has to come from the same
// address, and the session must be without the event stream it needs to be of use.
func (s *server) abandonedLocked(sess *session, clientIP string) bool {
	return sess.clientIP == clientIP && sess.stream == nil && time.Since(sess.streamLeft) >= takeoverDelay
}

func (s *server) removeSession(sess *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeSessionLocked(sess)
}

func (s *server) removeSessionLocked(sess *session) {
	if sess.closed {
		return
	}
	sess.closed = true
	close(sess.done)
	if s.realms[sess.realmID] == sess {
		delete(s.realms, sess.realmID)
	}
	if _, ok := s.sessions[sess.id]; ok {
		s.ipCounts[sess.clientIP]--
		if s.ipCounts[sess.clientIP] <= 0 {
			delete(s.ipCounts, sess.clientIP)
		}
	}
	delete(s.sessions, sess.id)
	for nonce, ch := range sess.pending {
		close(ch)
		delete(sess.pending, nonce)
	}
}

func (s *server) removeExpiredSession(sess *session, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.closed || !now.After(sess.expires) {
		return false
	}
	s.removeSessionLocked(sess)
	return true
}

func (s *server) registerPending(sess *session, nonce string) (chan punchResponsePayload, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.closed || len(sess.pending) >= maxPendingAttempts {
		return nil, false
	}
	if _, exists := sess.pending[nonce]; exists {
		// Nonce collision? Silently drop the attempt.
		return nil, false
	}
	ch := make(chan punchResponsePayload, 1)
	sess.pending[nonce] = ch
	return ch, true
}

func (s *server) deliverPending(sess *session, nonce string, payload punchResponsePayload) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.closed {
		return false
	}
	ch, ok := sess.pending[nonce]
	if !ok {
		return false
	}
	delete(sess.pending, nonce)
	select {
	case ch <- payload:
	default:
	}
	return true
}

func (s *server) cancelPending(sess *session, nonce string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(sess.pending, nonce)
}

func (s *server) sendEvent(sess *session, ev sessionEvent) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.closed {
		return false
	}
	select {
	case sess.events <- ev:
		return true
	default:
		return false
	}
}

func (s *server) reaper(ctx context.Context) {
	t := time.NewTicker(reaperInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.mu.Lock()
			now := time.Now()
			var expired []*session
			for _, sess := range s.sessions {
				if now.After(sess.expires) {
					expired = append(expired, sess)
				}
			}
			s.mu.Unlock()
			for _, sess := range expired {
				if s.removeExpiredSession(sess, now) {
					debugf("session expired realm=%s session=%s", sess.realmID, sess.id)
				}
			}
		}
	}

}
