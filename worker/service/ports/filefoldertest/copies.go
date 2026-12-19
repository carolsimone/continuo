package filefoldertest

import (
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
)

// Copies are kept copies under test: the port that gives them back, and the
// ways to keep one and to tell whether one is kept.
type Copies struct {
	ports.KeptCopies
	// Keep keeps a copy of size bytes under key, used after every copy kept
	// before it.
	Keep func(t *testing.T, key string, size int64)
	// Kept reports whether a copy is kept under key.
	Kept func(t *testing.T, key string) bool
}

// RunKeptCopiesContract holds the copies open builds, none kept, to the
// behaviour every ports.KeptCopies shares: it drops the copies used longest
// ago first, until the ones it dropped took the bytes asked for, returns what
// they took, and drops nothing for nothing asked.
func RunKeptCopiesContract(t *testing.T, open func(t *testing.T) Copies) {
	keepThree := func(t *testing.T) Copies {
		c := open(t)
		c.Keep(t, "parse-cache-a", 10_000)
		c.Keep(t, "parse-cache-b", 20_000)
		c.Keep(t, "parse-cache-c", 30_000)
		return c
	}
	t.Run("nothing asked drops nothing", func(t *testing.T) {
		c := keepThree(t)
		assert.Zero(t, c.GiveBack(0))
		for _, key := range []string{"parse-cache-a", "parse-cache-b", "parse-cache-c"} {
			assert.True(t, c.Kept(t, key), key)
		}
	})
	t.Run("the copies used longest ago go first, until they took the bytes asked for", func(t *testing.T) {
		c := keepThree(t)
		assert.Equal(t, int64(30_000), c.GiveBack(15_000))
		assert.False(t, c.Kept(t, "parse-cache-a"))
		assert.False(t, c.Kept(t, "parse-cache-b"))
		assert.True(t, c.Kept(t, "parse-cache-c"), "the copy used last stays")
	})
	t.Run("more than every copy took drops them all", func(t *testing.T) {
		c := keepThree(t)
		assert.Equal(t, int64(60_000), c.GiveBack(1<<30))
		assert.False(t, c.Kept(t, "parse-cache-c"))
		assert.Zero(t, c.GiveBack(1), "none is left to drop")
	})
}

// FakeCopies are kept copies in a Fake folder: each copy is the file
// cache/<key> of the folder, and keeping is using, so GiveBack drops them in
// the order they were kept.
type FakeCopies struct {
	folder *Fake

	mu    sync.Mutex
	order []string
	sizes map[string]int64
}

var _ ports.KeptCopies = (*FakeCopies)(nil)

// NewFakeCopies returns the copies of folder, none kept.
func NewFakeCopies(folder *Fake) *FakeCopies {
	return &FakeCopies{folder: folder, sizes: map[string]int64{}}
}

// Keep keeps a copy of size bytes under key, replacing one kept there.
func (c *FakeCopies) Keep(key string, size int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop(key)
	c.order = append(c.order, key)
	c.sizes[key] = size
	c.folder.Put(filefolder.Cache+"/"+key, size)
}

// Kept reports whether a copy is kept under key.
func (c *FakeCopies) Kept(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.sizes[key]
	return ok
}

// GiveBack implements ports.KeptCopies.
func (c *FakeCopies) GiveBack(bytes int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var freed int64
	for freed < bytes && len(c.order) > 0 {
		key := c.order[0]
		freed += c.sizes[key]
		c.drop(key)
	}
	return freed
}

// drop forgets the copy under key and deletes its file; the caller holds
// c.mu.
func (c *FakeCopies) drop(key string) {
	if _, ok := c.sizes[key]; !ok {
		return
	}
	delete(c.sizes, key)
	for i, k := range c.order {
		if k == key {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
	c.folder.Delete(filefolder.Cache + "/" + key)
}
