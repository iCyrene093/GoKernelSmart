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
// acknowledges everything that is sent, whatever becomes of it in the tunnel. Packets that
// arrive are no proof, as maybe only the other direction is dead.
type StallWatch struct {
	conn *quic.Conn

	mu     sync.Mutex
	latest time.Duration // RTT, each acknowledgement brings a new one
	since  time.Time     // of the first request that got no acknowledgement
}

func NewStallWatch(conn *quic.Conn) *StallWatch { return &StallWatch{conn: conn} }

// Sent must be called before something is sent that makes the peer answer.
func (w *StallWatch) Sent() {
	latest := w.conn.ConnectionStats().LatestRTT
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.since.IsZero() || w.latest != latest {
		w.latest, w.since = latest, time.Now()
	}
}

func (w *StallWatch) Stalled() bool {
	latest := w.conn.ConnectionStats().LatestRTT
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.since.IsZero() && w.latest == latest && time.Since(w.since) >= StallTimeout
}
