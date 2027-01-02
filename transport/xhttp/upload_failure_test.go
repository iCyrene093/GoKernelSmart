package xhttp

import (
	"context"
	"errors"
	"io"
	"net"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
	"github.com/stretchr/testify/require"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// The upload can have a connection of its own. When it breaks, the download may go on, but
// one without any data yet would wait forever for an answer to what got lost.
func TestStreamUpUploadFails(t *testing.T) {
	errLost := errors.New("lost")
	for _, answered := range []bool{false, true} {
		tcp, other := net.Pipe()
		defer other.Close()
		lose := make(chan struct{})
		body, server := io.Pipe()
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet {
				httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: tcp})
				go func() {
					<-req.Context().Done()
					_ = body.CloseWithError(req.Context().Err())
					_ = server.CloseWithError(req.Context().Err())
				}()
				return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
			}
			go io.Copy(io.Discard, req.Body)
			<-lose
			return nil, errLost
		})
		client, err := NewClient(&Config{Path: "/x", Host: "example.com", Mode: "stream-up"}, func() http.RoundTripper { return rt }, nil, false)
		require.NoError(t, err)
		conn, err := client.DialStreamUp(context.Background())
		require.NoError(t, err)
		_, err = conn.Write([]byte("request"))
		require.NoError(t, err)
		if answered {
			go server.Write([]byte("a"))
			_, err = io.ReadFull(conn, make([]byte, 1))
			require.NoError(t, err)
		}
		close(lose)
		read := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(conn, make([]byte, 1))
			read <- err
		}()
		if answered {
			require.Eventually(t, func() bool { _, err = conn.Write([]byte("more")); return err != nil }, time.Second, time.Millisecond)
			_, err = server.Write([]byte("b"))
			require.NoError(t, err)
			require.NoError(t, <-read)
		} else {
			select {
			case err = <-read:
				require.Error(t, err)
			case <-time.After(time.Second):
				t.Fatal("still waiting for an answer")
			}
		}
		_ = conn.Close()
		_ = client.Close()
	}
}

// A refused packet leaves both ends waiting: the server for it, and we for the answer.
func TestPacketUpUploadRefused(t *testing.T) {
	old := quietTimeout
	quietTimeout = 100 * time.Millisecond
	defer func() { quietTimeout = old }()
	tcp, other := net.Pipe()
	defer other.Close()
	body, server := io.Pipe()
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: tcp})
			go func() {
				<-req.Context().Done()
				_ = body.CloseWithError(req.Context().Err())
			}()
			return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
		}
		return &http.Response{StatusCode: http.StatusBadGateway, Body: http.NoBody}, nil
	})
	client, err := NewClient(&Config{Path: "/x", Host: "example.com", Mode: "packet-up"}, func() http.RoundTripper { return rt }, nil, false)
	require.NoError(t, err)
	defer client.Close()
	conn, err := client.DialPacketUp(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("request"))
	require.NoError(t, err)

	go func() { // what is on its way still arrives
		for i := 0; i < 10; i++ {
			time.Sleep(40 * time.Millisecond)
			_, _ = server.Write([]byte("a"))
		}
	}()
	read := make(chan error, 1)
	go func() {
		got, err := io.ReadAll(conn)
		if string(got) != "aaaaaaaaaa" {
			t.Errorf("got %q", got)
		}
		read <- err
	}()
	select {
	case err = <-read:
		require.Error(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting for an answer")
	}
}

// The server may have closed the connection of the upload while it was idle. Packets have a
// number, so they can be sent again, except when there is nothing that ever worked.
func TestPacketUpRepeats(t *testing.T) {
	errLost := errors.New("lost")
	for _, test := range []struct {
		lost   int // the packet
		reused bool
		want   string
	}{{0, false, ""}, {0, true, "01"}, {1, false, "01"}} {
		tcp, other := net.Pipe()
		defer other.Close()
		body, server := io.Pipe()
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet {
				httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: tcp})
				go func() {
					<-req.Context().Done()
					_ = body.CloseWithError(req.Context().Err())
				}()
				return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
			}
			httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Reused: test.reused})
			data, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			if path.Base(req.URL.Path) != string(data) {
				t.Errorf("%s has %q", req.URL.Path, data)
			}
			if string(data) == strconv.Itoa(test.lost) {
				test.lost = -1
				return nil, errLost
			}
			go server.Write(data)
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})
		client, err := NewClient(&Config{Path: "/x", Host: "example.com", Mode: "packet-up"}, func() http.RoundTripper { return rt }, nil, false)
		require.NoError(t, err)
		conn, err := client.DialPacketUp(context.Background())
		require.NoError(t, err)
		var got []byte
		for _, data := range []string{"0", "1"} {
			if _, err = conn.Write([]byte(data)); err != nil {
				break
			}
			answer := make([]byte, 1)
			if _, err = io.ReadFull(conn, answer); err != nil {
				break
			}
			got = append(got, answer...)
		}
		require.Equal(t, test.want, string(got))
		_ = conn.Close()
		_ = client.Close()
	}
}

func TestObfsPaddingDefaults(t *testing.T) {
	for _, placement := range []string{"", PlacementQueryInHeader, PlacementCookie, PlacementHeader, PlacementQuery} {
		config := &Config{Path: "/x", Host: "example.com", XPaddingObfsMode: true, XPaddingPlacement: placement}
		req, err := http.NewRequest(http.MethodGet, "https://example.com/x", nil)
		require.NoError(t, err)
		require.NoError(t, config.FillDownloadRequest(req, "session"))
		value, _ := config.ExtractXPaddingFromRequest(req, true)
		require.True(t, config.IsPaddingValid(value, 0, 0, ""), placement)
	}
}
