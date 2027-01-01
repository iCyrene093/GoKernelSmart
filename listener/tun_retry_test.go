package listener

import (
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/sing_tun"

	"github.com/stretchr/testify/require"
)

func stubTun(t *testing.T, delays int, failures int64) (starts *atomic.Int64) {
	oldNew, oldDelays := newTunListener, tunRetryDelays
	t.Cleanup(func() {
		tunGeneration.Add(1)
		tunMux.Lock()
		defer tunMux.Unlock()
		newTunListener, tunRetryDelays = oldNew, oldDelays
		tunLister, LastTunConf = nil, LC.Tun{}
	})
	tunRetryDelays = nil
	for i := 0; i < delays; i++ {
		tunRetryDelays = append(tunRetryDelays, 50*time.Millisecond)
	}
	starts = new(atomic.Int64)
	newTunListener = func(LC.Tun, C.Tunnel, ...inbound.Addition) (*sing_tun.Listener, error) {
		if starts.Add(1) <= failures {
			return nil, errors.New("device busy")
		}
		return &sing_tun.Listener{}, nil
	}
	return starts
}

func tunRunning() bool {
	tunMux.Lock()
	defer tunMux.Unlock()
	return tunLister != nil && LastTunConf.Enable
}

func TestTunStartIsRetried(t *testing.T) {
	starts := stubTun(t, 3, 2)
	ReCreateTun(LC.Tun{Enable: true}, nil)
	require.False(t, tunRunning())
	ReloadTun() // must not end the attempts
	require.Eventually(t, tunRunning, 5*time.Second, 10*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	require.EqualValues(t, 3, starts.Load())
}

func TestTunRetryStopsWhenDisabled(t *testing.T) {
	starts := stubTun(t, 3, 1)
	ReCreateTun(LC.Tun{Enable: true}, nil)
	ReCreateTun(LC.Tun{Enable: false}, nil)
	time.Sleep(300 * time.Millisecond)
	require.False(t, tunRunning())
	require.EqualValues(t, 1, starts.Load())
}

func TestTunRetryGoesOn(t *testing.T) {
	starts := stubTun(t, 2, 5) // more failures than delays
	ReCreateTun(LC.Tun{Enable: true}, nil)
	require.False(t, tunRunning())
	require.Eventually(t, tunRunning, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 6, starts.Load())
}

func TestTunFileDescriptorIsNotRetried(t *testing.T) {
	starts := stubTun(t, 2, 100)
	ReCreateTun(LC.Tun{Enable: true, FileDescriptor: 9}, nil)
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 1, starts.Load())
}
