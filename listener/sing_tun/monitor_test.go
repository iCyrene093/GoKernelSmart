package sing_tun

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"

	"github.com/metacubex/sing/common/control"
	"github.com/metacubex/sing/common/x/list"

	tun "github.com/metacubex/sing-tun"
	"github.com/stretchr/testify/require"
)

func TestSpaced(t *testing.T) {
	calls := atomic.NewInt32(0)
	f := spaced(func() { calls.Add(1) }, 200*time.Millisecond)
	f()
	require.EqualValues(t, 1, calls.Load(), "the first call is not delayed")
	f()
	f()
	require.EqualValues(t, 1, calls.Load())
	require.Eventually(t, func() bool { return calls.Load() == 2 }, time.Second, 5*time.Millisecond, "the last update must not be lost")
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 2, calls.Load())
	f()
	require.EqualValues(t, 3, calls.Load())
}

type testMonitor struct {
	callbacks list.List[tun.NetworkUpdateCallback]
}

func (m *testMonitor) Start() error { return nil }
func (m *testMonitor) Close() error { return nil }
func (m *testMonitor) RegisterCallback(callback tun.NetworkUpdateCallback) *list.Element[tun.NetworkUpdateCallback] {
	return m.callbacks.PushBack(callback)
}
func (m *testMonitor) UnregisterCallback(element *list.Element[tun.NetworkUpdateCallback]) {
	m.callbacks.Remove(element)
}

type countingFinder struct {
	control.InterfaceFinder
	updates atomic.Int32
}

func (f *countingFinder) Update() error {
	f.updates.Add(1)
	return f.InterfaceFinder.Update()
}

// Updates that never pause must not keep it from looking for the default interface.
func TestSpacedMonitor(t *testing.T) {
	network := &testMonitor{}
	finder := &countingFinder{InterfaceFinder: DefaultInterfaceFinder}
	monitor, err := tun.NewDefaultInterfaceMonitor(spacedMonitor{network}, nil, tun.DefaultInterfaceMonitorOptions{InterfaceFinder: finder})
	require.NoError(t, err)
	require.NoError(t, monitor.Start())
	defer monitor.Close()
	started := finder.updates.Load()
	for start := time.Now(); time.Since(start) < 2500*time.Millisecond; time.Sleep(50 * time.Millisecond) {
		for _, callback := range network.callbacks.Array() {
			callback()
		}
	}
	require.GreaterOrEqual(t, finder.updates.Load(), started+2)
}

func TestLater(t *testing.T) {
	calls := atomic.NewInt32(0)
	f := later(func() { calls.Add(1) }, 50*time.Millisecond)
	f()
	f()
	require.EqualValues(t, 0, calls.Load())
	time.Sleep(150 * time.Millisecond)
	require.EqualValues(t, 1, calls.Load())
	f()
	time.Sleep(150 * time.Millisecond)
	require.EqualValues(t, 2, calls.Load())
}
