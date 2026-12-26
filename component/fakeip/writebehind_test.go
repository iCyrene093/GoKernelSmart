package fakeip

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"

	"github.com/metacubex/bbolt"
	"github.com/stretchr/testify/require"
)

func openFakeIPCache(t *testing.T, path string) *cachefile.CacheFile {
	db, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second, NoStatistics: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return &cachefile.CacheFile{DB: db}
}

func cachefilePool(t *testing.T, cache *cachefile.CacheFile, prefix netip.Prefix) *Pool {
	pool, err := New(Options{IPNet: prefix, Size: 10})
	require.NoError(t, err)
	pool.store = newCachefileStore(cache, prefix)
	pool.restoreState()
	return pool
}

func TestPool_CachefileDoesNotWaitForDisk(t *testing.T) {
	prefix := netip.MustParsePrefix("198.18.0.1/16")
	path := filepath.Join(t.TempDir(), "cache.db")
	cache := openFakeIPCache(t, path)
	pool := cachefilePool(t, cache, prefix)

	tx, err := cache.DB.Begin(true) // a slow transaction of someone else
	require.NoError(t, err)
	done := make(chan struct{})
	ips := make(map[string]netip.Addr)
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			host := fmt.Sprintf("host%d.com", i)
			ips[host] = pool.Lookup(host)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup waits for the disk")
	}
	other := cachefilePool(t, cache, prefix) // after a reload
	for host, ip := range ips {
		got, ok := other.LookBack(ip)
		require.True(t, ok)
		require.Equal(t, host, got)
		require.Equal(t, ip, other.Lookup(host))
	}
	require.NoError(t, tx.Rollback())

	pool.StoreState()
	require.NoError(t, cache.DB.Close())
	restarted := cachefilePool(t, openFakeIPCache(t, path), prefix)
	for host, ip := range ips {
		got, ok := restarted.LookBack(ip)
		require.True(t, ok)
		require.Equal(t, host, got)
	}
	require.NotContains(t, ips, restarted.Lookup("new.com"))
	require.Equal(t, pool.offset.Next(), restarted.offset)
}

func TestPool_CachefileWorksWithoutDisk(t *testing.T) {
	prefix := netip.MustParsePrefix("198.18.0.1/16")
	path := filepath.Join(t.TempDir(), "cache.db")
	require.NoError(t, openFakeIPCache(t, path).DB.Close())
	db, err := bbolt.Open(path, 0o444, &bbolt.Options{ReadOnly: true})
	require.NoError(t, err)
	defer os.Remove(path)
	defer db.Close()
	pool := cachefilePool(t, &cachefile.CacheFile{DB: db}, prefix)
	pool.Lookup("") // must not matter to the others
	ip := pool.Lookup("foo.com")
	time.Sleep(50 * time.Millisecond)
	host, ok := pool.LookBack(ip)
	require.True(t, ok)
	require.Equal(t, "foo.com", host)
	require.Equal(t, ip, pool.Lookup("foo.com"))
}

func TestPool_CachefileConcurrentFlush(t *testing.T) {
	prefix := netip.MustParsePrefix("192.168.0.0/24") // small, so that addresses are reused
	cache := openFakeIPCache(t, filepath.Join(t.TempDir(), "cache.db"))
	pool := cachefilePool(t, cache, prefix)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				pool.Lookup(fmt.Sprintf("host%d-%d.com", g, i))
			}
		}(g)
	}
	wg.Wait()
	require.NoError(t, cache.FakeIpStore().Flush())
	for ip := pool.first; ip.Less(pool.last); ip = ip.Next() {
		host, ok := pool.LookBack(ip)
		require.True(t, ok)
		require.Equal(t, ip, pool.Lookup(host))
	}
	require.NoError(t, pool.FlushFakeIP())
	require.False(t, pool.Exist(pool.first))
	require.Equal(t, pool.first, pool.Lookup("again.com"))
}
