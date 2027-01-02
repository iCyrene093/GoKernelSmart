package cachefile

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/profile"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/bbolt"
)

var (
	initOnce     sync.Once
	fileMode     os.FileMode = 0o666
	defaultCache *CacheFile

	errDamaged = errors.New("damaged cache file")

	bucketSelected         = []byte("selected")
	bucketFakeip           = []byte("fakeip")
	bucketFakeip6          = []byte("fakeip6")
	bucketETag             = []byte("etag")
	bucketSubscriptionInfo = []byte("subscriptioninfo")
	bucketSmartStats       = []byte("smart_stats")
	bucketStorage          = []byte("storage")
)

// CacheFile store and update the cache file
type CacheFile struct {
	DB *bbolt.DB

	fakeIpOnce sync.Once
	fakeIp     *FakeIpStore
	fakeIp6    *FakeIpStore
}

func (c *CacheFile) SetSelected(group, selected string) {
	if !profile.StoreSelected.Load() {
		return
	} else if c.DB == nil {
		return
	}

	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket, err := t.CreateBucketIfNotExists(bucketSelected)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(group), []byte(selected))
	})
	if err != nil {
		log.Warnln("[CacheFile] write cache to %s failed: %s", c.DB.Path(), err.Error())
		return
	}
}

func (c *CacheFile) SelectedMap() map[string]string {
	if !profile.StoreSelected.Load() {
		return nil
	} else if c.DB == nil {
		return nil
	}

	mapping := map[string]string{}
	c.DB.View(func(t *bbolt.Tx) error {
		bucket := t.Bucket(bucketSelected)
		if bucket == nil {
			return nil
		}

		c := bucket.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			mapping[string(k)] = string(v)
		}
		return nil
	})
	return mapping
}

func (c *CacheFile) Close() error {
	return c.DB.Close()
}

func openCache() (db *bbolt.DB, err error) {
	// The file is memory-mapped, reading behind the end of a truncated one is a
	// fault that would end the process without this.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			if db != nil {
				_ = db.Close()
			}
			db, err = nil, fmt.Errorf("%w: %v", errDamaged, r)
		}
	}()
	db, err = bbolt.Open(C.Path.Cache(), fileMode, &bbolt.Options{Timeout: time.Second, NoStatistics: true})
	if err != nil {
		return nil, err
	}
	// Opened before because that locks the file, another process may use it.
	if err = verifyFile(C.Path.Cache()); err == nil {
		err = db.View(func(t *bbolt.Tx) error {
			return t.ForEach(func(_ []byte, b *bbolt.Bucket) error {
				return readBucket(b)
			})
		})
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// readBucket visits every page of b. bbolt panics on a damaged page, and that
// has to happen here instead of in a connection using the cache later.
func readBucket(b *bbolt.Bucket) error {
	return b.ForEach(func(k, v []byte) error {
		if v == nil {
			if nested := b.Bucket(k); nested != nil {
				return readBucket(nested)
			}
			return nil
		}
		if len(v) > 0 {
			runtime.KeepAlive(v[0] ^ v[len(v)-1])
		}
		return nil
	})
}

func initCache() {
	db, err := openCache()
	if errors.Is(err, bbolt.ErrInvalid) || errors.Is(err, bbolt.ErrChecksum) || errors.Is(err, bbolt.ErrVersionMismatch) || errors.Is(err, errDamaged) {
		log.Warnln("[CacheFile] invalid cache file: %s", err.Error())
		if err = os.Remove(C.Path.Cache()); err != nil {
			log.Warnln("[CacheFile] remove invalid cache file error: %s", err.Error())
		} else {
			log.Infoln("[CacheFile] remove invalid cache file and create new one")
			db, err = openCache()
		}
	}
	if err != nil {
		log.Warnln("[CacheFile] can't open cache file: %s", err.Error())
	}

	defaultCache = &CacheFile{
		DB: db,
	}
}

// Cache return singleton of CacheFile
func Cache() *CacheFile {
	initOnce.Do(initCache)

	return defaultCache
}
