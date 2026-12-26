package outboundgroup

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	// udpSilence is how long a UDP session may stay without an answer before its proxy
	// gets tested. Most proxies open one without asking the server, so there is no
	// error when that is down, and with nothing but UDP the group would stay on it
	// until the next regular health check.
	udpSilence = 5 * time.Second
	// udpSilenceMin is the same for a session that is closed.
	udpSilenceMin = 2 * time.Second
	// udpSilencePause ends the wait for an answer. Keepalives often get none.
	udpSilencePause = 10 * time.Second
	// udpSilenceTestInterval limits the tests of one proxy, as the missing answer
	// alone is no proof. The destination may be down or the traffic one-way.
	udpSilenceTestInterval = 30 * time.Second
)

// udpSilenceTests remembers when the proxies of a group were tested because of silence.
type udpSilenceTests struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (t *udpSilenceTests) allow(name string, now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for name, last := range t.last {
		if now.Sub(last) >= udpSilenceTestInterval {
			delete(t.last, name)
		}
	}
	if _, recent := t.last[name]; recent {
		return false
	}
	if t.last == nil {
		t.last = map[string]time.Time{}
	}
	t.last[name] = now
	return true
}

// watchUDPSilence tests proxy when pc gets no answers. If that fails it calls
// healthCheck and closes pc, so the next packet goes through another proxy.
func (gb *GroupBase) watchUDPSilence(pc C.PacketConn, proxy C.Proxy, testUrl, expectedStatus string, healthCheck func()) C.PacketConn {
	switch proxy.Type() {
	case C.Direct, C.Compatible, C.Reject, C.RejectDrop, C.Pass, C.Dns:
		return pc
	}
	if testUrl == "" {
		return pc
	}
	return newSilentPacketConn(pc, func() (dead bool) {
		if !gb.udpSilenceTests.allow(proxy.Name(), time.Now()) {
			return !proxy.AliveForTestUrl(testUrl)
		}
		if proxy.AliveForTestUrl(testUrl) {
			expected, _ := utils.NewUnsignedRanges[uint16](expectedStatus)
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(gb.testTimeout)*time.Millisecond)
			defer cancel()
			_, _ = proxy.URLTest(ctx, testUrl, expected)
			if proxy.AliveForTestUrl(testUrl) {
				return false
			}
		}
		log.Warnln("because %s in %s doesn't answer UDP and failed a test, activate health check", proxy.Name(), gb.Name())
		healthCheck()
		return !proxy.AliveForTestUrl(testUrl)
	})
}

type silentPacketConn struct {
	C.PacketConn
	test func() (dead bool)

	mu      sync.Mutex
	since   time.Time // of the first packet after the last answer
	last    time.Time // packet
	timer   *time.Timer
	testing bool
	closed  bool
}

func newSilentPacketConn(pc C.PacketConn, test func() (dead bool)) C.PacketConn {
	return &silentPacketConn{PacketConn: pc, test: test}
}

func (c *silentPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	c.sent(time.Now()) // before the write, which can block
	return c.PacketConn.WriteTo(b, addr)
}

func (c *silentPacketConn) sent(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.since.IsZero() || now.Sub(c.last) > udpSilencePause {
		c.since = now
	}
	c.last = now
	if c.timer == nil {
		c.timer = time.AfterFunc(udpSilence, c.expired)
	} else if !c.testing && now.Sub(c.since) >= udpSilence {
		c.startTest()
	}
}

// expired is only for the first packet, more of them check on their own.
func (c *silentPacketConn) expired() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && !c.testing && !c.since.IsZero() && time.Since(c.since) >= udpSilence {
		c.startTest()
	}
}

func (c *silentPacketConn) startTest() {
	c.testing = true
	since := c.since
	go func() {
		dead := c.test()
		c.mu.Lock()
		c.testing = false
		dead = dead && !c.closed && c.since == since // still no answer
		if !dead && c.since == since {
			c.since = time.Now() // wait again before the next one
		}
		c.mu.Unlock()
		if dead {
			_ = c.Close()
		}
	}()
}

func (c *silentPacketConn) answered() {
	c.mu.Lock()
	c.since = time.Time{}
	c.mu.Unlock()
}

func (c *silentPacketConn) ReadFrom(b []byte) (n int, addr net.Addr, err error) {
	n, addr, err = c.PacketConn.ReadFrom(b)
	if err == nil {
		c.answered()
	}
	return
}

func (c *silentPacketConn) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	data, put, addr, err = c.PacketConn.WaitReadFrom()
	if err == nil {
		c.answered()
	}
	return
}

func (c *silentPacketConn) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		if c.timer != nil {
			c.timer.Stop()
		}
		if !c.testing && !c.since.IsZero() && time.Since(c.since) >= udpSilenceMin {
			c.testing = true
			go c.test() // a client like that of DNS gave up
		}
	}
	c.mu.Unlock()
	return c.PacketConn.Close()
}

func (c *silentPacketConn) Upstream() any { return c.PacketConn }
