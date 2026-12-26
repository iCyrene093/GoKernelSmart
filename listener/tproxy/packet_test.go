package tproxy

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/nat"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

type noopSender struct{ C.PacketSender }

func TestWaitLocalConn(t *testing.T) {
	const local, remote = "192.0.2.1:1000", "192.0.2.2:53"
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer conn.Close()

	for name, created := range map[string]*net.UDPConn{"created": conn, "failed": nil} {
		for _, early := range []bool{true, false} {
			table := nat.New()
			table.GetOrCreate(local, func() C.PacketSender { return noopSender{} })
			cond, loaded := table.GetOrCreateLockForLocalConn(local, remote)
			require.False(t, loaded)
			waiting, loaded := table.GetOrCreateLockForLocalConn(local, remote)
			require.True(t, loaded)

			finish := func() {
				if created != nil {
					table.AddForLocalConn(local, remote, created)
				}
				cond.L.Lock()
				table.DeleteLockForLocalConn(local, remote)
				cond.L.Unlock()
				cond.Broadcast()
			}
			if early { // the holder is done before anyone waits
				finish()
			}

			var wg sync.WaitGroup
			results := make(chan *net.UDPConn, 4)
			for i := 0; i < cap(results); i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					results <- waitLocalConn(waiting, table, local, remote)
				}()
			}
			if !early {
				time.Sleep(20 * time.Millisecond)
				finish()
			}
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s early=%v: a reply waits forever", name, early)
			}
			for i := 0; i < cap(results); i++ {
				require.Equal(t, created, <-results)
			}
		}
	}
}
