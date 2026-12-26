package masque

import (
	"sync"
	"time"

	"github.com/metacubex/quic-go"
)

// StallTimeout is how long nothing may arrive on a connection that was asked for
// something before it is taken as dead. The idle timeout of QUIC takes 30 seconds.
const StallTimeout = 5 * time.Second

// StallWatch notices when the path of a QUIC connection died. A living peer
// acknowledges everything that is sent, whatever becomes of it in the tunnel.
type StallWatch struct {
	conn *quic.Conn

	mu       sync.Mutex
	received uint64
	since    time.Time // of the first request after which nothing arrived
}

func NewStallWatch(conn *quic.Conn) *StallWatch { return &StallWatch{conn: conn} }

// Sent must be called before something is sent that makes the peer answer.
func (w *StallWatch) Sent() {
	received := w.conn.ConnectionStats().PacketsReceived
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.since.IsZero() || w.received != received {
		w.received, w.since = received, time.Now()
	}
}

func (w *StallWatch) Stalled() bool {
	received := w.conn.ConnectionStats().PacketsReceived
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.since.IsZero() && w.received == received && time.Since(w.since) >= StallTimeout
}
