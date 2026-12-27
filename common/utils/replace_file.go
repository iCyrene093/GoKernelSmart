package utils

import (
	"os"
	"path/filepath"
)

// ReplaceFile writes a file like [os.WriteFile], but leaves the old one as it is until all
// of the new one is on the disk. A disk that is full, or a loss of power, would otherwise
// destroy the old contents too.
func ReplaceFile(path string, data []byte, perm os.FileMode) error {
	if target, err := filepath.EvalSymlinks(path); err == nil {
		path = target // keep the link
	}
	old, err := os.Stat(path)
	if err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		if err = os.WriteFile(path, data, perm); err != nil {
			_ = os.Remove(path) // there was none, so rather none than a part
		}
		return err
	}

	written, err := replaceFile(path, data, old.Mode().Perm())
	if err == nil {
		return nil
	}
	// The directory may be read-only, or the file a mount point. A small disk may have no
	// space for both, but the new one must fit into that of the old one then.
	if written < len(data) && int64(len(data)) > old.Size()+int64(written) {
		return err
	}
	return os.WriteFile(path, data, perm)
}

// replaceFile returns how much could be written. It is all of it when no file could be
// created, as this says nothing about the space.
func replaceFile(path string, data []byte, perm os.FileMode) (written int, err error) {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return len(data), err
	}
	defer func() {
		_ = file.Close()
		if err != nil {
			_ = os.Remove(file.Name())
		}
	}()
	if written, err = file.Write(data); err != nil {
		return
	}
	if err = file.Sync(); err != nil {
		return 0, err
	}
	_ = file.Chmod(perm)
	if err = file.Close(); err != nil {
		return
	}
	return written, os.Rename(file.Name(), path)
}
