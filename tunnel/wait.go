package tunnel

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

const (
	// maxHandleWait is a bit longer than the providers are waited for.
	maxHandleWait = 35 * time.Second
	// maxHandleWaiting limits the connections that are kept at the same time.
	maxHandleWaiting = 1024
)

var errNotRunning = errors.New("tunnel is not running")

var (
	statusMux     sync.Mutex
	runningCh     = make(chan struct{}) // closed while the tunnel is running
	handleWaiting atomic.Int32
)

func setStatus(s TunnelStatus) {
	statusMux.Lock()
	defer statusMux.Unlock()
	wasRunning := status.Load() == Running
	if wasRunning && s != Running {
		runningCh = make(chan struct{})
	}
	status.Store(s)
	if !wasRunning && s == Running {
		close(runningCh)
	}
}

// waitHandle is isHandle for connections and UDP sessions, which may come while a config is applied.
// Refusing them would interrupt every application then, for as long as a provider
// takes to download, so they wait until the tunnel is running.
func waitHandle(t C.Type) bool {
	if isHandle(t) {
		return true
	}
	if t == C.INNER { // applying the config may wait for this one
		return false
	}
	if handleWaiting.Add(1) > maxHandleWaiting {
		handleWaiting.Add(-1)
		return false
	}
	defer handleWaiting.Add(-1)

	timer := time.NewTimer(maxHandleWait)
	defer timer.Stop()
	for {
		statusMux.Lock()
		ch := runningCh
		statusMux.Unlock()
		select {
		case <-ch:
			if isHandle(t) {
				return true
			}
		case <-timer.C:
			return false
		}
	}
}
