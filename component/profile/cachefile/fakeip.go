package cachefile

import (
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/bbolt"
)

const fakeIpRetryInterval = 30 * time.Second

// FakeIpStore writes behind. Callers hold the lock of the fake ip pool, which every
// connection needs too, so they must not wait for the disk. A write that fails stays
// visible, or else no new host would be reachable while the disk is full or read-only.
type FakeIpStore struct {
	*CacheFile
	bucketName []byte

	writeMu sync.Mutex // held during a transaction, taken before mu

	mu         sync.RWMutex
	pending    map[string]fakeIpWrite // not in the database yet
	generation uint64
	flushing   bool
}

type fakeIpWrite struct {
	value      []byte // nil deletes the key
	generation uint64
}

func (c *CacheFile) initFakeIpStores() {
	c.fakeIpOnce.Do(func() {
		c.fakeIp = &FakeIpStore{CacheFile: c, bucketName: bucketFakeip}
		c.fakeIp6 = &FakeIpStore{CacheFile: c, bucketName: bucketFakeip6}
	})
}

// FakeIpStore always returns the same store, a pool created by a reload has to
// see what the previous one didn't write yet.
func (c *CacheFile) FakeIpStore() *FakeIpStore {
	c.initFakeIpStores()
	return c.fakeIp
}

func (c *CacheFile) FakeIpStore6() *FakeIpStore {
	c.initFakeIpStores()
	return c.fakeIp6
}

func (c *FakeIpStore) get(key []byte, found func(value []byte)) {
	if c.DB == nil {
		return
	}
	c.mu.RLock()
	write, ok := c.pending[string(key)]
	c.mu.RUnlock()
	if ok {
		if write.value != nil {
			found(write.value)
		}
		return
	}
	_ = c.DB.View(func(t *bbolt.Tx) error {
		if bucket := t.Bucket(c.bucketName); bucket != nil {
			if v := bucket.Get(key); v != nil {
				found(v)
			}
		}
		return nil
	})
}

func (c *FakeIpStore) put(key, value []byte) {
	// A key the database refuses would keep everything else from being written.
	if c.DB == nil || len(key) == 0 || len(key) > bbolt.MaxKeySize {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == nil {
		c.pending = make(map[string]fakeIpWrite)
	}
	c.pending[string(key)] = fakeIpWrite{value: value, generation: c.generation}
	if !c.flushing {
		c.flushing = true
		go c.flushLoop()
	}
}

func (c *FakeIpStore) flushLoop() {
	for {
		err := c.Flush()
		if err != nil {
			log.Warnln("[CacheFile] write cache to %s failed: %s", c.DB.Path(), err.Error())
		}
		c.mu.Lock()
		if len(c.pending) == 0 || errors.Is(err, bbolt.ErrDatabaseNotOpen) {
			c.flushing = false
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		if err != nil {
			time.Sleep(fakeIpRetryInterval)
		}
	}
}

// Flush writes everything that is pending.
func (c *FakeIpStore) Flush() error {
	if c.DB == nil {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	type entry struct{ key, value []byte }
	c.mu.Lock()
	generation := c.generation
	c.generation++
	entries := make([]entry, 0, len(c.pending))
	for key, write := range c.pending {
		entries = append(entries, entry{[]byte(key), write.value})
	}
	c.mu.Unlock()
	if len(entries) == 0 {
		return nil
	}

	err := c.DB.Update(func(t *bbolt.Tx) error {
		bucket, err := t.CreateBucketIfNotExists(c.bucketName)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if e.value == nil {
				err = bucket.Delete(e.key)
			} else {
				err = bucket.Put(e.key, e.value)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for key, write := range c.pending {
		if write.generation <= generation {
			delete(c.pending, key)
		}
	}
	if len(c.pending) == 0 {
		c.pending = nil
	}
	return nil
}

func (c *FakeIpStore) GetByHost(host string) (ip netip.Addr, exist bool) {
	c.get([]byte(host), func(value []byte) {
		ip, exist = netip.AddrFromSlice(value)
	})
	return
}

func (c *FakeIpStore) PutByHost(host string, ip netip.Addr) {
	c.put([]byte(host), ip.AsSlice())
}

func (c *FakeIpStore) GetByIP(ip netip.Addr) (host string, exist bool) {
	c.get(ip.AsSlice(), func(value []byte) {
		host, exist = string(value), true
	})
	return
}

func (c *FakeIpStore) PutByIP(ip netip.Addr, host string) {
	c.put(ip.AsSlice(), append([]byte{}, host...))
}

func (c *FakeIpStore) DelByIP(ip netip.Addr) {
	host, exist := c.GetByIP(ip)
	if !exist {
		return
	}
	c.put(ip.AsSlice(), nil)
	c.put([]byte(host), nil)
}

func (c *FakeIpStore) FlushFakeIP() error {
	if c.DB == nil {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	err := c.DB.Update(func(t *bbolt.Tx) error {
		bucket := t.Bucket(c.bucketName)
		if bucket == nil {
			return nil
		}
		return t.DeleteBucket(c.bucketName)
	})
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = nil
	return nil
}
