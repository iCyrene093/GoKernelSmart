package utils

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplaceFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	write := func(data string) {
		require.NoError(t, ReplaceFile(path, []byte(data), 0o666))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, data, string(got))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, entry := range entries {
			require.False(t, filepath.Ext(entry.Name()) == ".tmp", entry.Name())
		}
	}
	write("one")
	if runtime.GOOS == "windows" {
		write("two")
		return
	}
	require.NoError(t, os.Chmod(path, 0o600))
	write("two")
	stat, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), stat.Mode().Perm())

	target := filepath.Join(dir, "target")
	require.NoError(t, os.Rename(path, target))
	require.NoError(t, os.Symlink(target, path))
	write("three")
	stat, err = os.Lstat(path)
	require.NoError(t, err)
	require.NotZero(t, stat.Mode()&os.ModeSymlink)
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "three", string(got))
}

// Run it with a small file system, for example a mounted image, to see that a full disk
// keeps the old file.
func TestReplaceFileFullDisk(t *testing.T) {
	dir := os.Getenv("SMALL_DISK")
	if dir == "" {
		t.Skip("SMALL_DISK is not set")
	}
	path, fill := filepath.Join(dir, "file"), filepath.Join(dir, "fill")
	defer os.Remove(path)
	defer os.Remove(fill)
	old := bytes.Repeat([]byte("old "), 100_000)
	require.NoError(t, ReplaceFile(path, old, 0o666))
	require.Error(t, os.WriteFile(fill, make([]byte, 1<<30), 0o666))

	require.Error(t, ReplaceFile(path, bytes.Repeat([]byte("large"), 100_000), 0o666))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, old, got)

	fits := bytes.Repeat([]byte("new"), 100_000)
	require.NoError(t, ReplaceFile(path, fits, 0o666))
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, fits, got)
}
