package route

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestListen(t *testing.T) {
	cfg := &Config{}
	require.Nil(t, cfg.listen("test", "no address"), "never possible")

	l := cfg.listen("test", "127.0.0.1:0")
	require.NotNil(t, l)
	defer l.Close()

	done := make(chan net.Listener)
	go func() { done <- cfg.listen("test", l.Addr().String()) }()
	select {
	case <-done:
		t.Fatal("must go on")
	case <-time.After(100 * time.Millisecond):
	}
	current.Store(&Config{})
	select {
	case l := <-done:
		require.Nil(t, l, "replaced")
	case <-time.After(15 * time.Second):
		t.Fatal("must end")
	}
}
