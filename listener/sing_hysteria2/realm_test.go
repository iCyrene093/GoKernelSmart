package sing_hysteria2

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

// fakeRealm is a realm server whose behaviour the tests change.
type fakeRealm struct {
	session atomic.Value // the registration it knows
	down    atomic.Bool
	mute    atomic.Bool // doesn't acknowledge heartbeats
	stall   atomic.Int32
	acks    chan struct{}
}

func (f *fakeRealm) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.down.Load() {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	if r.URL.Path == "/v1/realm" {
		_, _ = io.WriteString(w, "{}")
		return
	}
	if r.Header.Get("Authorization") != f.session.Load() {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if strings.HasSuffix(r.URL.Path, "/heartbeat") {
		body, _ := io.ReadAll(r.Body)
		if string(body) != "{}" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if f.stall.Add(-1) >= 0 {
			<-r.Context().Done()
			return
		}
		if !f.mute.Load() {
			f.acks <- struct{}{}
		}
		return
	}
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	for {
		select {
		case <-f.acks:
			_, _ = io.WriteString(w, "event: heartbeat_ack\n\n")
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
			return
		}
	}
}

type realmTest struct {
	*testing.T
	*fakeRealm
	transport *realmTransport
	url       string
	resets    atomic.Int32
}

func forRealms(t *testing.T, test func(t *realmTest)) {
	for _, h2 := range []bool{false, true} {
		h2 := h2
		t.Run(map[bool]string{false: "http1", true: "http2"}[h2], func(t *testing.T) {
			t.Parallel()
			f := &fakeRealm{acks: make(chan struct{}, 16)}
			f.session.Store("Bearer a")
			server := httptest.NewUnstartedServer(f)
			server.EnableHTTP2 = h2
			server.StartTLS()
			t.Cleanup(func() {
				server.CloseClientConnections()
				server.Close()
			})
			transport := newRealmTransport(&http.Transport{
				TLSClientConfig:       &tls.Config{InsecureSkipVerify: true},
				ForceAttemptHTTP2:     h2,
				ResponseHeaderTimeout: time.Second,
			})
			rt := &realmTest{T: t, fakeRealm: f, transport: transport, url: server.URL}
			transport.reset = func() { rt.resets.Add(1) }
			test(rt)
		})
	}
}

func (t *realmTest) request(ctx context.Context, method, path, session string) (*http.Response, error) {
	var body io.Reader
	if method == http.MethodPost {
		body = strings.NewReader("{}")
	}
	request, err := http.NewRequestWithContext(ctx, method, t.url+path, body)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+session)
	return t.transport.RoundTrip(request)
}

func (t *realmTest) heartbeat(session string) int {
	response, err := t.request(context.Background(), http.MethodPost, "/v1/realm/heartbeat", session)
	require.NoError(t, err)
	_ = response.Body.Close()
	return response.StatusCode
}

func (t *realmTest) events(session string) *http.Response {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	response, err := t.request(ctx, http.MethodGet, "/v1/realm/events", session)
	require.NoError(t, err)
	return response
}

// ended tells when a body ends, and reads everything until then.
func ended(body io.Reader) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, body)
	}()
	return done
}

func within(t *realmTest, done <-chan struct{}, limit time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatal("took too long")
	}
}

func TestRealmUnknownSession(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		t.session.Store("Bearer b")
		result := make(chan int, 1)
		go func() { result <- t.events("a").StatusCode }()
		require.Eventually(t, func() bool { return t.resets.Load() == 1 }, 2*time.Second, 10*time.Millisecond)
		select {
		case <-result:
			t.Fatal("returned without a new registration")
		case <-time.After(200 * time.Millisecond):
		}
		response, err := t.request(context.Background(), http.MethodPost, "/v1/realm", "token")
		require.NoError(t, err)
		_ = response.Body.Close()
		select {
		case status := <-result:
			require.Equal(t, http.StatusUnauthorized, status)
		case <-time.After(time.Second):
			t.Fatal("did not notice the registration")
		}
	})
}

// The service may ask with the session before although it just got a new one.
func TestRealmOutdatedSession(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		t.session.Store("Bearer b")
		require.Equal(t, http.StatusOK, t.heartbeat("b"))
		start := time.Now()
		require.Equal(t, http.StatusUnauthorized, t.events("a").StatusCode)
		require.Less(t, time.Since(start), realmResetInterval+2*time.Second)
	})
}

func TestRealmUnreachable(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		t.down.Store(true)
		time.AfterFunc(realmRetryInterval/2, func() { t.down.Store(false) })
		start := time.Now()
		require.Equal(t, http.StatusOK, t.events("a").StatusCode)
		require.Less(t, time.Since(start), 2*realmRetryInterval)

		t.down.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := t.request(ctx, http.MethodGet, "/v1/realm/events", "a")
		require.True(t, errors.Is(err, context.DeadlineExceeded), err)
	})
}

func TestRealmRegistrationEndsStream(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		done := ended(t.events("a").Body)
		response, err := t.request(context.Background(), http.MethodPost, "/v1/realm", "token")
		require.NoError(t, err)
		_ = response.Body.Close()
		within(t, done, time.Second)
	})
}

func TestRealmSilentStream(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		done := ended(t.events("a").Body)
		require.Equal(t, http.StatusOK, t.heartbeat("a"))
		select {
		case <-done:
			t.Fatal("closed a stream that is alive")
		case <-time.After(realmAckTimeout + 500*time.Millisecond):
		}
		t.mute.Store(true)
		require.Equal(t, http.StatusOK, t.heartbeat("a"))
		within(t, done, realmAckTimeout+time.Second)
	})
}

// A realm server that never sends acknowledgements has no dead streams.
func TestRealmWithoutAcknowledgements(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		t.mute.Store(true)
		done := ended(t.events("a").Body)
		require.Equal(t, http.StatusOK, t.heartbeat("a"))
		select {
		case <-done:
			t.Fatal("closed a stream that is alive")
		case <-time.After(realmAckTimeout + 500*time.Millisecond):
		}
	})
}

func TestRealmHeartbeatRetry(t *testing.T) {
	forRealms(t, func(t *realmTest) {
		done := ended(t.events("a").Body)
		t.stall.Store(1)
		start := time.Now()
		require.Equal(t, http.StatusOK, t.heartbeat("a"))
		require.Less(t, time.Since(start), 3*time.Second)
		within(t, done, time.Second) // it shared the connection that failed
	})
}
