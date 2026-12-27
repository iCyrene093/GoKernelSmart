package tunnel

import (
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestWaitHandle(t *testing.T) {
	old := Status()
	defer setStatus(old)

	wait := func(typ C.Type) chan bool {
		result := make(chan bool, 1)
		go func() { result <- waitHandle(typ) }()
		return result
	}
	get := func(result chan bool) bool {
		select {
		case ok := <-result:
			return ok
		case <-time.After(5 * time.Second):
			t.Fatal("still waiting")
			return false
		}
	}

	for i := 0; i < 2; i++ {
		OnSuspend()
		require.False(t, get(wait(C.INNER)))
		result := wait(C.SOCKS5)
		OnInnerLoading()
		require.True(t, get(wait(C.INNER)))
		select {
		case <-result:
			t.Fatal("didn't wait")
		case <-time.After(20 * time.Millisecond):
		}
		OnRunning()
		OnRunning()
		require.True(t, get(result))
		require.True(t, get(wait(C.SOCKS5)))
	}

	OnSuspend()
	handleWaiting.Store(maxHandleWaiting)
	require.False(t, get(wait(C.SOCKS5)))
	require.EqualValues(t, maxHandleWaiting, handleWaiting.Load())
	handleWaiting.Store(0)
}
