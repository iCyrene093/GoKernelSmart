package cachefile

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/bbolt"
	"github.com/stretchr/testify/require"
)

func randomWrites(t *testing.T, db *bbolt.DB, r *rand.Rand, n, maxValue int) {
	for ; n > 0; n-- {
		err := db.Update(func(tx *bbolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte{byte('a' + r.Intn(4))})
			if err == nil && r.Intn(3) == 0 {
				b, err = b.CreateBucketIfNotExists([]byte{byte(r.Intn(3))})
			}
			if err != nil {
				return err
			}
			if r.Intn(40) == 0 {
				for name := 'a'; name < 'e' && tx.Bucket([]byte{byte(name)}) != nil; name++ {
					err = tx.DeleteBucket([]byte{byte(name)})
				}
				return err
			}
			for i := r.Intn(100); i > 0 && err == nil; i-- {
				key := []byte(fmt.Sprintf("key%d", r.Intn(3000)))
				if r.Intn(3) == 0 {
					err = b.Delete(key)
				} else {
					err = b.Put(key, bytes.Repeat([]byte{1}, r.Intn(maxValue)))
				}
			}
			return err
		})
		if err != nil {
			// bbolt doesn't always succeed to delete a bucket with others inside
			require.ErrorContains(t, err, "delete bucket")
		}
	}
}

func TestVerifyGoodFiles(t *testing.T) {
	for seed := 0; seed < 24; seed++ {
		r := rand.New(rand.NewSource(int64(seed)))
		path := filepath.Join(t.TempDir(), "cache.db")
		options := &bbolt.Options{NoSync: true, PageSize: []int{1024, 4096, 16384, 65536}[seed%4], NoFreelistSync: seed%5 == 4}
		if seed%2 == 0 {
			options.FreelistType = bbolt.FreelistMapType
		}
		db, err := bbolt.Open(path, 0o600, options)
		require.NoError(t, err)
		require.NoError(t, verifyFile(path))
		for i := 0; i < 15; i++ {
			randomWrites(t, db, r, 1+r.Intn(10), []int{10, 300, 20000}[seed%3])
			require.NoError(t, verifyFile(path), "seed %d", seed)
		}
		require.NoError(t, db.Close())
	}
}

// The list of free pages has another format from 65535 on.
func TestVerifyManyFreePages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{NoSync: true, PageSize: 1024})
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("a"))
		for i := 0; i < 70000 && err == nil; i++ {
			err = b.Put([]byte(fmt.Sprintf("%08d", i)), make([]byte, 900))
		}
		return err
	}))
	require.NoError(t, db.Update(func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte("a")) }))
	randomWrites(t, db, rand.New(rand.NewSource(1)), 3, 10)
	require.Greater(t, db.Stats().FreePageN+db.Stats().PendingPageN, 0xFFFF)
	require.NoError(t, verifyFile(path))
}

// Some of the pages written last are as before, like after a loss of power.
func TestVerifyLostWrites(t *testing.T) {
	damaged := 0
	for seed := 0; seed < 200; seed++ {
		r := rand.New(rand.NewSource(int64(seed)))
		dir := t.TempDir()
		path := filepath.Join(dir, "cache.db")
		db, err := bbolt.Open(path, 0o600, &bbolt.Options{NoSync: true})
		require.NoError(t, err)
		randomWrites(t, db, r, 40, 300)
		old, err := os.ReadFile(path)
		require.NoError(t, err)
		randomWrites(t, db, r, 1+r.Intn(4), 300)
		now, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		page := os.Getpagesize()
		for i := 2 * page; i+page <= len(old); i += page {
			if r.Intn(4) == 0 {
				copy(now[i:i+page], old[i:])
			}
		}
		require.NoError(t, os.WriteFile(path, now, 0o600))
		if err = verifyFile(path); err != nil {
			require.ErrorIs(t, err, errDamaged)
			damaged++
		}

		C.SetHomeDir(dir)
		if db, err = openCache(); err != nil {
			require.True(t, errors.Is(err, errDamaged), err)
			continue
		}
		randomWrites(t, db, r, 30, 300) // panicked
		require.NoError(t, db.Close())
	}
	require.Greater(t, damaged, 10)
}

type brokenDisk struct {
	*bytes.Reader
	behind int64
}

func (d brokenDisk) ReadAt(b []byte, offset int64) (int, error) {
	if offset >= d.behind {
		return 0, errors.New("input/output error")
	}
	return d.Reader.ReadAt(b, offset)
}

// The file must not be replaced when it can't be read now.
func TestVerifyReadError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{NoSync: true, PageSize: 4096})
	require.NoError(t, err)
	randomWrites(t, db, rand.New(rand.NewSource(1)), 5, 300)
	require.NoError(t, db.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	for _, behind := range []int64{0, 4096, 8192, 20000} {
		err = verify(brokenDisk{bytes.NewReader(data), behind})
		require.Error(t, err)
		require.NotErrorIs(t, err, errDamaged)
	}
	require.NoError(t, verify(bytes.NewReader(data)))
	require.ErrorIs(t, verify(bytes.NewReader(data[:9000])), errDamaged)
	require.ErrorIs(t, verify(bytes.NewReader(nil)), errDamaged)
}
