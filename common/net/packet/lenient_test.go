package packet

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

func TestOutage(t *testing.T) {
	var o outage
	down := &net.OpError{Op: "write", Net: "udp", Err: os.NewSyscallError("sendmsg", outageErrors[1])}
	now := time.Hour
	if o.hides(down, now) {
		t.Fatal("must fail at once when nothing was sent yet")
	}
	if o.hides(nil, now) {
		t.Fatal("success needs no change")
	}
	if !o.hides(down, now) || !o.hides(down, now+outageTolerance-1) {
		t.Fatal("must survive a short outage")
	}
	if o.hides(net.ErrClosed, now) || o.hides(errors.New("other"), now) {
		t.Fatal("must return other errors")
	}
	if o.hides(down, now+outageTolerance) {
		t.Fatal("must give up")
	}
	o.hides(nil, now+outageTolerance)
	if !o.hides(down, now+outageTolerance+1) {
		t.Fatal("must start again after a packet was sent")
	}
}

func TestLenientPacketConn(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := NewLenientPacketConn(pc)
	defer c.Close()
	if n, err := c.WriteTo([]byte("test"), c.LocalAddr()); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	b := make([]byte, 10)
	if n, _, err := c.ReadFrom(b); err != nil || string(b[:n]) != "test" {
		t.Fatal(n, err)
	}
	pc.Close()
	if _, err := c.WriteTo([]byte("test"), c.LocalAddr()); !errors.Is(err, net.ErrClosed) {
		t.Fatal("a closed socket must say so", err)
	}
}
