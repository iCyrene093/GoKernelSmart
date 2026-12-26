package log

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOutputDoesNotBlock(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	o := newOutput(w, 20*time.Millisecond)
	line := []byte(strings.Repeat("x", 1023) + "\n")
	start := time.Now()
	for i := 0; i < 1000; i++ { // more than the pipe holds
		n, err := o.Write(line)
		require.NoError(t, err)
		require.Equal(t, len(line), n)
	}
	require.Less(t, time.Since(start), 5*time.Second)
	require.True(t, o.stalled)

	read := make(chan []byte)
	go func() {
		b, _ := io.ReadAll(r)
		read <- b
	}()
	require.Eventually(t, func() bool {
		_, _ = o.Write([]byte("again\n"))
		return !o.stalled
	}, 5*time.Second, 10*time.Millisecond)
	_, _ = o.Write([]byte("last\n"))
	require.NoError(t, w.Close())
	b := <-read
	require.True(t, bytes.HasSuffix(b, []byte("last\n")))
	require.Contains(t, string(b), "messages are lost")
}

func TestOutputKeepsOrder(t *testing.T) {
	var buf bytes.Buffer
	o := newOutput(&buf, time.Second)
	want := ""
	for i := 0; i < 1000; i++ {
		s := strings.Repeat("a", i%7) + "\n"
		want += s
		_, _ = o.Write([]byte(s))
	}
	require.Equal(t, want, buf.String())
}
