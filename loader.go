package coherent

import (
	"context"
	"hash/maphash"
	"sync/atomic"
)

// Loader fetches the authoritative value for a key on a cache miss (typically an
// RPC or HTTP call to the owner service).
type Loader[K comparable, V any] func(ctx context.Context, key K) (V, error)

// genStripes is the number of invalidation-generation stripes. Keys that share a
// stripe only cost an occasional skipped cache fill, never a stale one.
const genStripes = 256

// LoadingCache wraps a Cache with read-through loading and stampede protection:
// concurrent misses for the same key collapse into a single Loader call.
//
// LoadingCache is itself a Cache. Pass the LoadingCache, not the cache it wraps,
// to NewHandler: its Delete and Clear record each invalidation so that a load
// which was already in flight when the invalidation arrived is never cached.
// Without this, a value read from the owner just before a change would be stored
// just after the change's invalidation, and served stale until TTL.
type LoadingCache[K comparable, V any] struct {
	Cache[K, V]
	loader Loader[K, V]
	group  *flightGroup[K, V]

	seed  maphash.Seed
	gens  [genStripes]atomic.Uint64
	epoch atomic.Uint64 // bumped by Clear
}

var _ Cache[string, int] = (*LoadingCache[string, int])(nil)

// NewLoadingCache returns a LoadingCache backed by cache, filling misses via
// loader.
func NewLoadingCache[K comparable, V any](cache Cache[K, V], loader Loader[K, V]) *LoadingCache[K, V] {
	return &LoadingCache[K, V]{
		Cache:  cache,
		loader: loader,
		group:  newFlightGroup[K, V](),
		seed:   maphash.MakeSeed(),
	}
}

func (lc *LoadingCache[K, V]) gen(key K) *atomic.Uint64 {
	return &lc.gens[maphash.Comparable(lc.seed, key)%genStripes]
}

// Delete records an invalidation of key, then removes it from the cache.
func (lc *LoadingCache[K, V]) Delete(key K) {
	lc.gen(key).Add(1) // must precede the delete; see GetOrLoad
	lc.Cache.Delete(key)
}

// Clear records a full invalidation, then empties the cache.
func (lc *LoadingCache[K, V]) Clear() {
	lc.epoch.Add(1)
	lc.Cache.Clear()
}

// GetOrLoad returns the cached value for key, or loads it via the Loader on a
// miss and caches the result. Concurrent misses for the same key share one load;
// each caller waits only as long as its own ctx allows. A load error is returned
// and nothing is cached. If the key is invalidated while the load is in flight,
// the loaded value is returned to the callers but not cached.
func (lc *LoadingCache[K, V]) GetOrLoad(ctx context.Context, key K) (V, error) {
	if v, ok := lc.Get(key); ok {
		return v, nil
	}
	return lc.group.Do(ctx, key, func(ctx context.Context) (V, error) {
		// Re-check under the flight: another caller may have populated it.
		if v, ok := lc.Get(key); ok {
			return v, nil
		}
		g := lc.gen(key)
		g0, e0 := g.Load(), lc.epoch.Load()
		v, err := lc.loader(ctx, key)
		if err != nil {
			return v, err
		}
		if g.Load() != g0 || lc.epoch.Load() != e0 {
			return v, nil // invalidated mid-load: don't cache a possibly stale value
		}
		lc.Set(key, v)
		// An invalidation may have bumped the generation and run its delete
		// between our check and our Set. Because the bump happens before the
		// delete, re-checking after the Set catches every such interleaving.
		if g.Load() != g0 || lc.epoch.Load() != e0 {
			lc.Cache.Delete(key)
		}
		return v, nil
	})
}
