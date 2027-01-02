package hysteria2_realm

import (
	"bufio"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	LC "github.com/metacubex/mihomo/listener/config"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

type testClient struct {
	t   *testing.T
	url string
	ip  string
	*http.Client
}

func (c *testClient) request(method, path, token, body string) *http.Response {
	c.t.Helper()
	request, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	require.NoError(c.t, err)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Real-IP", c.ip)
	response, err := c.Do(request)
	require.NoError(c.t, err)
	return response
}

func (c *testClient) status(method, path, token, body string) int {
	c.t.Helper()
	response := c.request(method, path, token, body)
	_ = response.Body.Close()
	return response.StatusCode
}

func (c *testClient) register() (string, int) {
	c.t.Helper()
	response := c.request(http.MethodPost, "/v1/realm", "token", `{"addresses":["192.0.2.1:1"]}`)
	defer response.Body.Close()
	var registration struct {
		Session string `json:"session_id"`
	}
	_ = json.NewDecoder(response.Body).Decode(&registration)
	return registration.Session, response.StatusCode
}

func newTestListener(t *testing.T) (*Listener, func(ip string) *testClient) {
	l, err := New(LC.Hysteria2RealmServer{
		Listen:             "127.0.0.1:0",
		Token:              "token",
		TrustedProxyHeader: "X-Real-IP",
		RealmNamePattern:   DefaultRealmNamePattern,
	}, inbound.NewListenConfig(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, func(ip string) *testClient {
		transport := &http.Transport{}
		t.Cleanup(transport.CloseIdleConnections)
		return &testClient{t: t, url: "http://" + l.AddrList()[0].String(), ip: ip, Client: &http.Client{Transport: transport, Timeout: 20 * time.Second}}
	}
}

// A hysteria2 server that restarted must not wait until its earlier registration expires.
func TestRegisterAfterRestart(t *testing.T) {
	_, client := newTestListener(t)
	server, other := client("192.0.2.1"), client("192.0.2.2")
	session, status := server.register()
	require.Equal(t, http.StatusOK, status)

	events := server.request(http.MethodGet, "/v1/realm/events", session, "")
	require.Equal(t, http.StatusOK, events.StatusCode)
	time.Sleep(takeoverDelay + 200*time.Millisecond)
	_, status = server.register()
	require.Equal(t, http.StatusConflict, status, "the server is alive")

	_ = events.Body.Close()
	require.Eventually(t, func() bool {
		_, status := other.register()
		require.Equal(t, http.StatusConflict, status, "another server")
		_, status = server.register()
		return status == http.StatusOK
	}, takeoverDelay+2*time.Second, 200*time.Millisecond)
	require.Equal(t, http.StatusUnauthorized, server.status(http.MethodPost, "/v1/realm/heartbeat", session, "{}"))
}

// Only the latest event stream may receive the events: the one before it may be dead.
func TestEventStreamReplaced(t *testing.T) {
	_, client := newTestListener(t)
	server := client("192.0.2.1")
	session, status := server.register()
	require.Equal(t, http.StatusOK, status)

	first := server.request(http.MethodGet, "/v1/realm/events", session, "")
	defer first.Body.Close()
	second := server.request(http.MethodGet, "/v1/realm/events", session, "")
	defer second.Body.Close()
	_, err := bufio.NewReader(first.Body).ReadString('\n')
	require.Error(t, err)

	reader := bufio.NewReader(second.Body)
	for i := 0; i < 4; i++ {
		require.Equal(t, http.StatusOK, server.status(http.MethodPost, "/v1/realm/heartbeat", session, "{}"))
		for _, want := range []string{"event: heartbeat_ack\n", "data: ", "\n"} {
			line, err := reader.ReadString('\n')
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(line, want), line)
		}
	}
}

// A closed listener must not go on with the registrations nobody finds any more.
func TestCloseEndsConnections(t *testing.T) {
	l, client := newTestListener(t)
	server := client("192.0.2.1")
	session, status := server.register()
	require.Equal(t, http.StatusOK, status)
	events := server.request(http.MethodGet, "/v1/realm/events", session, "")
	defer events.Body.Close()

	require.NoError(t, l.Close())
	_, err := bufio.NewReader(events.Body).ReadString('\n')
	require.Error(t, err)
	request, err := http.NewRequest(http.MethodPost, server.url+"/v1/realm/heartbeat", strings.NewReader("{}"))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+session)
	_, err = server.Do(request)
	require.Error(t, err)
}
