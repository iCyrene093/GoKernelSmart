package xhttp

import (
	"context"
	"errors"
	"io"
	"net"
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
