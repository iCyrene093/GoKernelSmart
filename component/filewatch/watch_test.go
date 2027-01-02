package filewatch

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"

	"github.com/stretchr/testify/require"
)

var old = time.Now().Add(-time.Hour)

func write(t *testing.T, path string, content string, modTime time.Time) {
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	require.NoError(t, os.Chtimes(path, modTime, modTime))
}

func TestWatcherWithoutEvents(t *testing.T) {
	dir := t.TempDir()
	path, other := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	write(t, path, "1", old)
	write(t, other, "1", old)
	var calls, failures atomic.Int64
	w := newWatcher(func() bool {
		calls.Add(1)
		return failures.Add(-1) < 0
	}, 30*time.Millisecond, 200*time.Millisecond, []string{path, other})
	defer w.Close()
	if w.events != nil { // only the other way
		require.NoError(t, w.events.Close())
	}
	expect := func(n int64) {
		t.Helper()
		require.Eventually(t, func() bool { return calls.Load() == n }, 5*time.Second, time.Millisecond)
		time.Sleep(300 * time.Millisecond)
		require.Equal(t, n, calls.Load())
	}
	expect(0)

	write(t, other, "22", old)
	expect(1)
	write(t, other, "33", old.Add(time.Second))
	expect(2)

	// another file with the same time and size
	info, err := os.Stat(path)
	require.NoError(t, err)
	replacement := filepath.Join(dir, "c")
	write(t, replacement, "2", info.ModTime())
	require.NoError(t, os.Rename(replacement, path))
	expect(3)

	// still being written
	for i := 0; i < 100; i++ {
		write(t, path, strings.Repeat("x", 10+i), old)
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, int64(3), calls.Load())
	expect(4)

	// missing for a while
	require.NoError(t, os.Remove(path))
	expect(4)
	write(t, path, "again", old)
	expect(5)

	// again after a failure
	failures.Store(2)
	write(t, path, "it fails", old)
	expect(8)

	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
	write(t, path, "closed", old)
	expect(8)
}

func TestWatcherEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a")
	write(t, path, "1", old)
	calls := make(chan struct{}, 10)
	var w *Watcher
	w = New(func() bool {
		calls <- struct{}{}
		_ = w.Close() // must not deadlock
		return true
	}, path)
	if w.events == nil {
		t.Skip("no events")
	}
	require.NoError(t, os.WriteFile(path, []byte("2"), 0o600))
	select {
	case <-calls:
	case <-time.After(5 * time.Second):
		t.Fatal("not noticed")
	}
}
