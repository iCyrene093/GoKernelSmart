package v4

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	atomic2 "github.com/metacubex/mihomo/common/atomic"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/pool"
	"github.com/metacubex/mihomo/common/xsync"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/transport/tuic/types"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/randv2"
)

type ClientOption struct {
	Token                 [32]byte
	UdpRelayMode          types.UdpRelayMode
	RequestTimeout        time.Duration
	MaxUdpRelayPacketSize int
	FastOpen              bool
	MaxOpenStreams        int64
}

type udpInputs = xsync.Map[uint32, net.Conn]

type clientImpl struct {
	*ClientOption
	dialFn types.DialFunc
	udp    bool

	quicConn   *quic.Conn
	connMutex  sync.Mutex
	dialing    chan struct{}
	cancelDial context.CancelFunc
	statsConn  atomic.Pointer[quic.Conn]

	openStreams atomic.Int64
	closed      bool // guarded by connMutex

	udpInputMap *udpInputs

	// only ready for PoolClient
	lastVisited atomic2.TypedValue[time.Time]
}

func (t *clientImpl) OpenStreams() int64 {
	return t.openStreams.Load()
}

func (t *clientImpl) PacketsReceived() uint64 {
	if quicConn := t.statsConn.Load(); quicConn != nil {
		return quicConn.ConnectionStats().PacketsReceived
	}
	return 0
}

func (t *clientImpl) BytesReceived() uint64 {
	if quicConn := t.statsConn.Load(); quicConn != nil {
		return quicConn.ConnectionStats().BytesReceived
	}
	return 0
}

func (t *clientImpl) LastVisited() time.Time {
	return t.lastVisited.Load()
}

func (t *clientImpl) SetLastVisited(last time.Time) {
	t.lastVisited.Store(last)
}

func (t *clientImpl) getQuicConn(ctx context.Context) (*quic.Conn, error) {
	// Only one caller dials. Other callers keep their own deadlines.
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t.connMutex.Lock()
		if t.closed {
			t.connMutex.Unlock()
			return nil, types.ClientClosed
		}
		if conn := t.quicConn; conn != nil {
			t.connMutex.Unlock()
			return conn, nil
		}
		wait := t.dialing
		if wait == nil {
			break
		}
		t.connMutex.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	t.dialing = make(chan struct{})
	dialCtx, cancel := context.WithCancel(ctx)
	t.cancelDial = cancel
	t.connMutex.Unlock()

	quicConn, err := t.dialFn(dialCtx)
	cancel()

	t.connMutex.Lock()
	defer t.connMutex.Unlock()
	t.finishDialLocked()
	if err != nil {
		return nil, err
	}
	if t.closed || ctx.Err() != nil {
		err = ctx.Err()
		if t.closed {
			err = types.ClientClosed
		}
		go quicConn.CloseWithError(ProtocolError, err.Error())
		return nil, err
	}

	// Receivers and delayed cleanup must only touch their own connection.
	inputs := new(udpInputs)
	t.udpInputMap = inputs
	t.quicConn = quicConn
	t.statsConn.Store(quicConn)

	go func() {
		_ = t.sendAuthentication(quicConn)
	}()

	if t.udp {
		go func() {
			switch t.UdpRelayMode {
			case types.QUIC:
				_ = t.handleUniStream(quicConn, inputs)
			default: // native
				_ = t.handleMessage(quicConn, inputs)
			}
		}()
	}

	return quicConn, nil
}

func (t *clientImpl) sendAuthentication(quicConn *quic.Conn) (err error) {
	defer func() {
		t.deferQuicConn(quicConn, err)
	}()
	stream, err := quicConn.OpenUniStream()
	if err != nil {
		return err
	}
	buf := pool.GetBuffer()
	defer pool.PutBuffer(buf)
	err = NewAuthenticate(t.Token).WriteTo(buf)
	if err != nil {
		return err
	}
	_, err = buf.WriteTo(stream)
	if err != nil {
		return err
	}
	err = stream.Close()
	if err != nil {
		return
	}
	return nil
}

func (t *clientImpl) handleUniStream(quicConn *quic.Conn, inputs *udpInputs) (err error) {
	defer func() {
		t.deferQuicConn(quicConn, err)
	}()
	for {
		var stream *quic.ReceiveStream
		stream, err = quicConn.AcceptUniStream(context.Background())
		if err != nil {
			return err
		}
		go func() (err error) {
			var assocId uint32
			defer func() {
				t.deferQuicConn(quicConn, err)
				if err != nil && assocId != 0 {
					if val, ok := inputs.LoadAndDelete(assocId); ok {
						if conn, ok := val.(net.Conn); ok {
							_ = conn.Close()
						}
					}
				}
				stream.CancelRead(0)
			}()
			reader := bufio.NewReader(stream)
			commandHead, err := ReadCommandHead(reader)
			if err != nil {
				return
			}
			switch commandHead.TYPE {
			case PacketType:
				var packet Packet
				packet, err = ReadPacketWithHead(commandHead, reader)
				if err != nil {
					return
				}
				if t.udp && t.UdpRelayMode == types.QUIC {
					assocId = packet.ASSOC_ID
					if val, ok := inputs.Load(assocId); ok {
						if conn, ok := val.(net.Conn); ok {
							writer := bufio.NewWriterSize(conn, packet.BytesLen())
							_ = packet.WriteTo(writer)
							_ = writer.Flush()
						}
					}
				}
			}
			return
		}()
	}
}

func (t *clientImpl) handleMessage(quicConn *quic.Conn, inputs *udpInputs) (err error) {
	defer func() {
		t.deferQuicConn(quicConn, err)
	}()
	for {
		var message []byte
		message, err = quicConn.ReceiveDatagram(context.Background())
		if err != nil {
			return err
		}
		go func() (err error) {
			var assocId uint32
			defer func() {
				t.deferQuicConn(quicConn, err)
				if err != nil && assocId != 0 {
					if val, ok := inputs.LoadAndDelete(assocId); ok {
						if conn, ok := val.(net.Conn); ok {
							_ = conn.Close()
						}
					}
				}
			}()
			reader := bytes.NewBuffer(message)
			commandHead, err := ReadCommandHead(reader)
			if err != nil {
				return
			}
			switch commandHead.TYPE {
			case PacketType:
				var packet Packet
				packet, err = ReadPacketWithHead(commandHead, reader)
				if err != nil {
					return
				}
				if t.udp && t.UdpRelayMode == types.NATIVE {
					assocId = packet.ASSOC_ID
					if val, ok := inputs.Load(assocId); ok {
						if conn, ok := val.(net.Conn); ok {
							_, _ = conn.Write(message)
						}
					}
				}
			}
			return
		}()
	}
}

func (t *clientImpl) deferQuicConn(quicConn *quic.Conn, err error) {
	var netError net.Error
	if err != nil && errors.As(err, &netError) {
		t.forceClose(quicConn, err)
	}
}

func (t *clientImpl) forceClose(quicConn *quic.Conn, err error) {
	t.connMutex.Lock()
	if t.quicConn == nil || (quicConn != nil && quicConn != t.quicConn) {
		t.connMutex.Unlock()
		return
	}
	quicConn = t.quicConn
	inputs := t.udpInputMap
	t.quicConn = nil
	t.udpInputMap = nil
	t.statsConn.Store(nil)
	t.openStreams.Store(0)
	t.connMutex.Unlock()

	if inputs != nil {
		inputs.Range(func(key uint32, conn net.Conn) bool {
			_ = conn.Close()
			inputs.Delete(key)
			return true
		})
	}
	reason := ""
	if err != nil {
		reason = err.Error()
	}
	_ = quicConn.CloseWithError(ProtocolError, reason)
}

func (t *clientImpl) finishDialLocked() {
	if t.dialing != nil {
		close(t.dialing)
		t.dialing = nil
		t.cancelDial = nil
	}
}

func (t *clientImpl) Close() {
	t.connMutex.Lock()
	t.closed = true
	cancel := t.cancelDial
	t.finishDialLocked()
	idle := t.openStreams.Load() == 0
	t.connMutex.Unlock()
	if cancel != nil {
		cancel()
	}
	if idle {
		t.forceClose(nil, types.ClientClosed)
	}
}

// reserveLocked pairs registration with forceClose, which resets the count.
func (t *clientImpl) reserveLocked(conn *quic.Conn) error {
	if t.closed || t.quicConn != conn {
		return types.ClientClosed
	}
	if t.openStreams.Load() >= t.MaxOpenStreams {
		return types.TooManyOpenStreams
	}
	t.openStreams.Add(1)
	return nil
}

func (t *clientImpl) releaseStream(conn *quic.Conn) {
	t.connMutex.Lock()
	if conn != t.quicConn {
		t.connMutex.Unlock()
		return
	}
	last := t.openStreams.Add(-1) == 0 && t.closed
	t.connMutex.Unlock()
	if last {
		t.forceClose(conn, types.ClientClosed)
	}
}

func (t *clientImpl) DialContext(ctx context.Context, metadata *C.Metadata) (net.Conn, error) {
	quicConn, err := t.getQuicConn(ctx)
	if err != nil {
		return nil, err
	}
	t.connMutex.Lock()
	err = t.reserveLocked(quicConn)
	t.connMutex.Unlock()
	if err != nil {
		return nil, err
	}
	stream, err := func() (stream net.Conn, err error) {
		defer func() {
			t.deferQuicConn(quicConn, err)
		}()
		buf := pool.GetBuffer()
		defer pool.PutBuffer(buf)
		err = NewConnect(NewAddress(metadata)).WriteTo(buf)
		if err != nil {
			t.releaseStream(quicConn)
			return nil, err
		}
		quicStream, err := quicConn.OpenStream()
		if err != nil {
			t.releaseStream(quicConn)
			// The server may allow fewer streams than MaxOpenStreams or release
			// them later than we do, let the pool open another connection.
			var limitErr *quic.StreamLimitReachedError
			if errors.As(err, &limitErr) {
				err = types.TooManyOpenStreams
			}
			return nil, err
		}
		stream = types.NewQuicStreamConn(
			quicStream,
			quicConn.LocalAddr(),
			quicConn.RemoteAddr(),
			func() {
				time.AfterFunc(C.DefaultTCPTimeout, func() {
					t.releaseStream(quicConn)
				})
			},
		)
		_, err = buf.WriteTo(stream)
		if err != nil {
			_ = stream.Close()
			return nil, err
		}
		return stream, err
	}()
	if err != nil {
		return nil, err
	}

	bufConn := N.NewBufferedConn(stream)
	response := func() error {
		if t.RequestTimeout > 0 {
			_ = bufConn.SetReadDeadline(time.Now().Add(t.RequestTimeout))
		}
		response, err := ReadResponse(bufConn)
		if err != nil {
			_ = bufConn.Close()
			return err
		}
		if response.IsFailed() {
			_ = bufConn.Close()
			return errors.New("connect failed")
		}
		_ = bufConn.SetReadDeadline(time.Time{})
		return nil
	}
	if t.FastOpen {
		return N.NewEarlyConn(bufConn, response), nil
	}
	// Only the synchronous response is part of dialing. Once handed off
	// (including FastOpen), the stream must outlive the dial context.
	done := N.SetupContextForConn(ctx, stream)
	err = response()
	done(&err)
	if err != nil {
		return nil, err
	}
	return bufConn, nil
}

func (t *clientImpl) ListenPacket(ctx context.Context, metadata *C.Metadata) (net.PacketConn, error) {
	quicConn, err := t.getQuicConn(ctx)
	if err != nil {
		return nil, err
	}
	t.connMutex.Lock()
	defer t.connMutex.Unlock()
	if err = t.reserveLocked(quicConn); err != nil {
		return nil, err
	}
	if t.udpInputMap == nil {
		t.udpInputMap = new(udpInputs)
	}
	inputs := t.udpInputMap

	pipe1, pipe2 := N.Pipe()
	var connId uint32
	for {
		connId = randv2.Uint32()
		_, loaded := inputs.LoadOrStore(connId, pipe1)
		if !loaded {
			break
		}
	}
	pc := &quicStreamPacketConn{
		connId:                connId,
		quicConn:              quicConn,
		inputConn:             N.NewBufferedConn(pipe2),
		udpRelayMode:          t.UdpRelayMode,
		maxUdpRelayPacketSize: t.MaxUdpRelayPacketSize,
		deferQuicConnFn:       t.deferQuicConn,
		closeDeferFn: func() {
			inputs.Delete(connId)
			time.AfterFunc(C.DefaultUDPTimeout, func() {
				t.releaseStream(quicConn)
			})
		},
	}
	return pc, nil
}

type Client struct {
	*clientImpl // use an independent pointer to let Finalizer can work no matter somewhere handle an influence in clientImpl inner
}

func (t *Client) DialContext(ctx context.Context, metadata *C.Metadata) (net.Conn, error) {
	conn, err := t.clientImpl.DialContext(ctx, metadata)
	if err != nil {
		return nil, err
	}
	return N.NewRefConn(conn, t), err
}

func (t *Client) ListenPacket(ctx context.Context, metadata *C.Metadata) (net.PacketConn, error) {
	pc, err := t.clientImpl.ListenPacket(ctx, metadata)
	if err != nil {
		return nil, err
	}
	return N.NewRefPacketConn(pc, t), nil
}

func (t *Client) forceClose() {
	t.clientImpl.forceClose(nil, types.ClientClosed)
}

func NewClient(clientOption *ClientOption, udp bool, dialFn types.DialFunc) *Client {
	ci := &clientImpl{
		ClientOption: clientOption,
		dialFn:       dialFn,
		udp:          udp,
	}
	c := &Client{ci}
	runtime.SetFinalizer(c, closeClient)
	log.Debugln("New TuicV4 Client at %p", c)
	return c
}

func closeClient(client *Client) {
	log.Debugln("Close TuicV4 Client at %p", client)
	client.forceClose()
}
