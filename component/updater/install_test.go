package updater

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInstallKeepsUsableExecutable(t *testing.T) {
	setup := func(t *testing.T) (current, update, backup string) {
		dir := t.TempDir()
		current, update = filepath.Join(dir, "mihomo"), filepath.Join(dir, "meta-update", "mihomo-new")
		backup = filepath.Join(dir, "meta-backup", "mihomo")
		require.NoError(t, os.Mkdir(filepath.Dir(update), 0o755))
		require.NoError(t, os.WriteFile(current, []byte("old"), 0o755))
		return
	}
	content := func(path string) string {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(b)
	}

	t.Run("missing", func(t *testing.T) {
		current, update, backup := setup(t)
		require.Error(t, (&CoreUpdater{}).install(update, current, backup, filepath.Dir(backup)))
		require.Equal(t, "old", content(current))
	})
	t.Run("empty", func(t *testing.T) {
		current, update, backup := setup(t)
		require.NoError(t, os.WriteFile(update, nil, 0o755))
		require.Error(t, (&CoreUpdater{}).install(update, current, backup, filepath.Dir(backup)))
		require.Equal(t, "old", content(current))
	})
	t.Run("ok", func(t *testing.T) {
		current, update, backup := setup(t)
		require.NoError(t, os.WriteFile(update, []byte("new"), 0o755))
		require.NoError(t, (&CoreUpdater{}).install(update, current, backup, filepath.Dir(backup)))
		require.Equal(t, "new", content(current))
		require.Equal(t, "old", content(backup))
	})
}
