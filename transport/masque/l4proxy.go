package masque

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
	"unsafe"

	"github.com/metacubex/mihomo/common/contextutils"
	N "github.com/metacubex/mihomo/common/net"

	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/http3"
	"golang.org/x/sync/semaphore"
)

const (
	L4ConnectSNI = "consumer-masque-proxy.cloudflareclient.com"
)

type DialQuicFn func(ctx context.Context) (net.PacketConn, *quic.Conn, error)

type L4Client struct {
	dialFn     DialQuicFn
	runLock    *semaphore.Weighted
	runCtx     context.Context
	clientConn *http3.ClientConn
}

func NewL4Client(runCtx context.Context, dialFn DialQuicFn) *L4Client {
	return &L4Client{
		dialFn:  dialFn,
		runLock: semaphore.NewWeighted(1),
		runCtx:  runCtx,
	}
}

// Close closes the client.
// The caller should cancel runCtx before calling Close
func (c *L4Client) Close() error {
	_ = c.runLock.Acquire(context.Background(), 1) // background context never returns error
	clientConn := c.clientConn
	c.clientConn = nil
	c.runLock.Release(1)

	if clientConn != nil {
		return clientConn.CloseWithError(0, "client closed")
	}
	return nil
}

func (c *L4Client) dialConn(ctx context.Context) (*http3.ClientConn, error) {
	err := c.runLock.Acquire(ctx, 1)
	if err != nil {
		return nil, err
	}
	defer c.runLock.Release(1)
	if c.clientConn != nil {
		return c.clientConn, nil
	}

	if err = c.runCtx.Err(); err != nil {
		return nil, err
	}

	dialCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := contextutils.AfterFunc(c.runCtx, cancel)
	defer stop()

	_, quicConn, err := c.dialFn(dialCtx)
	if err != nil {
		return nil, err
	}
	tr := &http3.Transport{}
	clientConn := tr.NewClientConn(quicConn)
	c.clientConn = clientConn
	return clientConn, nil
}

func (c *L4Client) openStream(ctx context.Context) (*http3.ClientConn, *http3.RequestStream, error) {
	for again := true; ; again = false {
		clientConn, err := c.dialConn(ctx)
		if err != nil {
			return nil, nil, err
		}
		stream, err := N.OpenStream(ctx, clientConn.OpenRequestStream)
		if err == nil {
			return clientConn, stream, nil
		}
		if ctx.Err() != nil || errors.Is(err, N.ErrStreamLimit) {
			return nil, nil, err // the connection is fine
		}
		c.forgetConn(clientConn)
		if !again {
			return nil, nil, err
		}
	}
}

// forgetConn lets new streams use another connection. Those of clientConn may still go on
// when the server only asked to open no more, and it is closed after the last then.
func (c *L4Client) forgetConn(clientConn *http3.ClientConn) {
	_ = c.runLock.Acquire(context.Background(), 1) // background context never returns error
	defer c.runLock.Release(1)
	if c.clientConn != clientConn {
		return
	}
	c.clientConn = nil
	stop := contextutils.AfterFunc(c.runCtx, func() { _ = clientConn.CloseWithError(0, "client closed") })
	contextutils.AfterFunc(clientConn.Context(), func() { stop() })
}

func (c *L4Client) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	clientConn, stream, err := c.openStream(ctx)
	if err != nil {
		return nil, err
	}
	// The stream keeps a slot of the connection until both directions are ended.
	abort := func() {
		stream.CancelRead(quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
		stream.CancelWrite(quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, "https://"+address, nil)
	if err != nil {
		abort()
		return nil, err
	}
	req.Host = address
	// Nothing below looks at ctx, and a server may never answer.
	stopAbort := contextutils.AfterFunc(ctx, abort)
	defer stopAbort()
	if err = stream.SendRequestHeader(req); err != nil {
		abort()
		return nil, err
	}
	response, err := stream.ReadResponse()
	if !stopAbort() && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		abort()
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		abort()
		return nil, fmt.Errorf("CONNECT rejected with status %d", response.StatusCode)
	}
	return &l4StreamConn{stream, clientConn}, nil
}

type l4StreamConn struct {
	*http3.RequestStream
	clientConn *http3.ClientConn
}

func (c *l4StreamConn) quicConn() *quic.Conn {
	return *(**quic.Conn)(unsafe.Pointer(c.clientConn)) // the first field of the http3.ClientConn is a *quic.Conn
}

func (c *l4StreamConn) LocalAddr() net.Addr {
	return c.quicConn().LocalAddr()
}

func (c *l4StreamConn) RemoteAddr() net.Addr {
	return c.quicConn().RemoteAddr()
}

func (c *l4StreamConn) Close() error {
	c.RequestStream.CancelRead(0)
	err := c.RequestStream.Close()
	// Close leaves a blocked Write blocked, even after the connection is gone.
	_ = c.RequestStream.SetWriteDeadline(time.Now())
	return err
}
