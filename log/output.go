package log

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	"golang.org/x/term"
)

const outputTimeout = time.Second

// output drops logs instead of waiting forever for whoever reads them. Every
// connection writes logs, so all of them would hang with a pipe that is full or a
// terminal that is paused.
type output struct {
	w       io.Writer
	timeout time.Duration
	writes  chan []byte
	done    chan struct{}

	// logrus doesn't call Write concurrently
	stalled bool
	dropped int
}

func newOutput(w io.Writer, timeout time.Duration) *output {
	o := &output{w: w, timeout: timeout, writes: make(chan []byte), done: make(chan struct{}, 1)}
	go func() {
		for b := range o.writes {
			_, _ = o.w.Write(b)
			o.done <- struct{}{}
		}
	}()
	return o
}

func (o *output) Write(p []byte) (int, error) {
	var b []byte // a stalled write may still read it after p is reused
	if o.stalled {
		select {
		case <-o.done:
		default:
			o.dropped++
			return len(p), nil
		}
		o.stalled = false
		b = append(b, fmt.Sprintf("time=%q level=warning msg=\"the log output was blocked, %d messages are lost\"\n", time.Now().Format(time.RFC3339Nano), o.dropped)...)
		o.dropped = 0
	}
	o.writes <- append(b, p...)

	timer := time.NewTimer(o.timeout)
	defer timer.Stop()
	select {
	case <-o.done:
	case <-timer.C:
		o.stalled = true
	}
	return len(p), nil
}

// coloredStdout is what logrus finds out by itself when it writes to os.Stdout directly.
func coloredStdout() bool {
	return runtime.GOOS != "windows" && term.IsTerminal(int(os.Stdout.Fd()))
}
