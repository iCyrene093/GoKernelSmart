package sing_hysteria2

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/log"
	hyRealm "github.com/metacubex/mihomo/transport/hysteria/realm"

	"github.com/metacubex/http"
	"github.com/metacubex/sing-quic/hysteria2/realm"
)

// startRealm registers the socket at the realm server and returns it for the service. It
// stands in for the realm options of the service, which needs the socket itself and can't
// be told to send the STUN queries in another way.
func (l *Listener) startRealm(pc net.PacketConn, options *realm.Options, control *realmTransport) (net.PacketConn, error) {
	stun := hyRealm.NewSTUN(options)
	started := make(chan struct{})
	resolvePlaceholders := options.Resolver
	options.Resolver = func(ctx context.Context, host string, ipv4, ipv6 bool) ([]netip.Addr, error) {
		<-started // no query may be sent before
		return resolvePlaceholders(ctx, host, ipv4, ipv6)
	}
	server, err := realm.NewServer(*options)
	if err != nil {
		return nil, err
	}
	control.reset = server.Reset
	ctx, cancel := context.WithCancel(context.Background())
	conn, err := server.Start(ctx, pc)
	if err != nil {
		cancel()
		return nil, err
	}
	conn.PacketConn = stun.Wrap(N.NewLenientPacketConn(pc))
	close(started)
	l.realm = server
	l.cancel = cancel
	go control.retryRealm(ctx)
	addRealmListener(l)
	return conn, nil
}

const (
	// realmRetryInterval is how often a realm server that can't be reached is tried.
	realmRetryInterval = 2 * time.Second
	// realmResetInterval is how often a missing registration is tried at first. The
	// service needs its STUN servers for that, and every try delays its heartbeat,
	// which doesn't, so after some tries it is left alone for longer.
	realmResetInterval     = 5 * time.Second
	realmResetTries        = 4
	realmLongResetInterval = 40 * time.Second
	// realmAckTimeout is how long the event stream may take to deliver the
	// acknowledgement that the realm server sends for every heartbeat.
	realmAckTimeout = 5 * time.Second
	// realmHeartbeatTries is how often one heartbeat is sent. The next one is half
	// a session's lifetime away.
	realmHeartbeatTries = 3
)

// realmTransport carries the requests of the service to its realm server and keeps
// the registration alive. The service alone notices only with its next heartbeat,
// 30 seconds later at worst, that a restarted realm server doesn't know it any more,
// waits up to 30 seconds longer before it opens its event stream again and never
// notices an event stream that died silently or belongs to an earlier registration.
// No client can connect until then.
type realmTransport struct {
	http.RoundTripper
	closeIdle func()
	reset     func() // makes the service check its registration
	reached   atomic.Bool
	// acknowledges is set when the realm server turned out to send acknowledgements
	acknowledges atomic.Bool

	access     sync.Mutex
	stream     *realmStream  // the open event stream
	registered chan struct{} // closed by the next registration
	session    string        // the latest registration that answered a heartbeat
}

func newRealmTransport(transport *http.Transport) *realmTransport {
	return &realmTransport{
		RoundTripper: transport,
		closeIdle:    transport.CloseIdleConnections,
		reset:        func() {},
		registered:   make(chan struct{}),
	}
}

func (t *realmTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	requestPath := request.URL.Path
	switch {
	case request.Method == http.MethodGet && strings.HasSuffix(requestPath, "/events"):
		return t.events(request)
	case request.Method == http.MethodPost && strings.HasSuffix(requestPath, "/heartbeat"):
		return t.heartbeat(request)
	}
	response, err := t.RoundTripper.RoundTrip(request)
	if err == nil && response.StatusCode/100 == 2 {
		if request.Method == http.MethodPost && path.Base(path.Dir(requestPath)) == "v1" {
			t.onRegistered()
		}
		t.reached.Store(true)
	}
	return response, err
}

func (t *realmTransport) onRegistered() {
	t.access.Lock()
	stream := t.stream
	t.stream = nil
	t.session = ""
	close(t.registered)
	t.registered = make(chan struct{})
	t.access.Unlock()
	if stream != nil { // of the earlier registration
		_ = stream.Close()
	}
}

// events opens the event stream. It returns only when there is something to do for
// the service, whose own retries get slower with every failure.
func (t *realmTransport) events(request *http.Request) (*http.Response, error) {
	ctx := request.Context()
	for try := 0; ; try++ {
		t.access.Lock()
		registered := t.registered
		t.access.Unlock()

		streamCtx, cancel := context.WithCancel(ctx)
		response, err := t.RoundTripper.RoundTrip(request.WithContext(streamCtx))
		switch {
		case err != nil:
		case response.StatusCode/100 == 2:
			stream := &realmStream{ReadCloser: response.Body, cancel: cancel}
			response.Body = stream
			t.access.Lock()
			outdated := registered != t.registered
			if !outdated {
				t.stream = stream
			}
			t.access.Unlock()
			if outdated {
				_ = stream.Close()
			}
			return response, nil
		case response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusNotFound:
			// The realm server doesn't know the registration: this request is
			// useless until there is a new one.
			t.awaitRegistration(ctx, request.Header.Get("Authorization"), registered)
			fallthrough
		case response.StatusCode/100 != 5:
			response.Body = &realmStream{ReadCloser: response.Body, cancel: cancel}
			return response, nil
		default:
			err = errors.New(response.Status)
			_ = response.Body.Close()
		}
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if try == 0 {
			log.Warnln("[Hysteria2] realm server can't be reached, retrying: %s", err)
		}
		t.closeIdle()
		timer := time.NewTimer(realmRetryInterval)
		select {
		case <-timer.C:
		case <-registered: // this request is of the registration before
			timer.Stop()
			return nil, err
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

// awaitRegistration returns when session, which the realm server doesn't know, has
// been replaced.
func (t *realmTransport) awaitRegistration(ctx context.Context, session string, registered chan struct{}) {
	for try := 1; ; try++ {
		t.reset()
		interval := realmResetInterval
		if try >= realmResetTries {
			interval = realmLongResetInterval
		}
		timer := time.NewTimer(interval)
		select {
		case <-registered:
			timer.Stop()
			return
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		t.access.Lock()
		current := t.session
		t.access.Unlock()
		if current != "" && current != session {
			return
		}
	}
}

// heartbeat renews the registration. It retries at once, as the next heartbeat is
// half a session's lifetime away, and finds out whether the event stream is alive.
func (t *realmTransport) heartbeat(request *http.Request) (response *http.Response, err error) {
	var body []byte
	if request.Body != nil {
		body, err = io.ReadAll(request.Body)
		_ = request.Body.Close()
		if err != nil {
			return nil, err
		}
	}
	for try := 1; ; try++ {
		t.access.Lock()
		stream := t.stream
		t.access.Unlock()
		var received uint64
		if stream != nil {
			received = stream.received.Load()
		}

		attempt := request.Clone(request.Context())
		if body != nil {
			attempt.Body = io.NopCloser(bytes.NewReader(body))
		}
		response, err = t.RoundTripper.RoundTrip(attempt)
		if err != nil {
			if try == realmHeartbeatTries || request.Context().Err() != nil {
				return nil, err
			}
			// The connection died, perhaps silently as after a change of the address.
			// The event stream opened before it has no better one.
			if stream != nil {
				_ = stream.Close()
				time.Sleep(100 * time.Millisecond) // until it has left its connection
			}
			t.closeIdle()
			continue
		}
		if response.StatusCode/100 == 2 {
			t.reached.Store(true)
			t.access.Lock()
			t.session = request.Header.Get("Authorization")
			t.access.Unlock()
			if stream != nil {
				time.AfterFunc(realmAckTimeout, func() {
					switch {
					case stream.received.Load() != received:
						t.acknowledges.Store(true)
					case t.acknowledges.Load() || received > 0:
						_ = stream.Close()
					}
				})
			}
		}
		return response, nil
	}
}

// realmStream is the body of an event stream.
type realmStream struct {
	io.ReadCloser
	cancel   context.CancelFunc
	received atomic.Uint64
}

func (s *realmStream) Read(b []byte) (int, error) {
	n, err := s.ReadCloser.Read(b)
	s.received.Add(uint64(n))
	return n, err
}

func (s *realmStream) Close() error {
	s.cancel() // also ends a blocked Read
	return s.ReadCloser.Close()
}

// retryRealm repeats the first registration until it succeeds. The service
// gives up when its STUN servers can't be reached, as happens when the network
// is not up yet, and only renews a registration that has worked.
func (t *realmTransport) retryRealm(ctx context.Context) {
	ticker := time.NewTicker(realmResetInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if t.reached.Load() {
				return
			}
			t.reset()
		}
	}
}

var (
	realmAccess    sync.Mutex
	realmListeners = make(map[*Listener]struct{})
)

func addRealmListener(l *Listener) {
	realmAccess.Lock()
	defer realmAccess.Unlock()
	realmListeners[l] = struct{}{}
}

func removeRealmListener(l *Listener) {
	realmAccess.Lock()
	defer realmAccess.Unlock()
	delete(realmListeners, l)
}

// LeaveRealms ends the registrations at the realm servers before the process ends.
// Until they expire after a minute, a realm server would refuse the next process
// and lead the clients to the old one.
func LeaveRealms() {
	realmAccess.Lock()
	listeners := realmListeners
	realmListeners = make(map[*Listener]struct{})
	realmAccess.Unlock()
	var group sync.WaitGroup
	for l := range listeners {
		l := l
		group.Add(1)
		go func() {
			defer group.Done()
			_ = l.realm.Close()
		}()
	}
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
}
