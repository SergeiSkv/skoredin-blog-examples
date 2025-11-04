package ringcache

import (
	"sync"
	"sync/atomic"
)

// HybridCache combines ring cache (fast path) with sync.Map (complete data)
type HybridCache struct {
	ring      *QuoteCache // Fast path
	fallback  *sync.Map   // Slow path (complete data)
	hits      atomic.Uint64
	fallbacks atomic.Uint64
}

// NewHybridCache creates a hybrid cache with specified ring cache size
func NewHybridCache(ringCacheSizePowerOf2 uint) *HybridCache {
	return &HybridCache{
		ring:     NewQuoteCache(ringCacheSizePowerOf2),
		fallback: &sync.Map{},
	}
}

// Get retrieves a quote, trying ring cache first, then fallback
func (hc *HybridCache) Get(symbol string) (*Quote, bool) {
	// Try ring cache first (fast path)
	if q, ok := hc.ring.Get(symbol); ok {
		hc.hits.Add(1)
		return q, true
	}

	// Fallback to sync.Map (slow path)
	hc.fallbacks.Add(1)
	if v, ok := hc.fallback.Load(symbol); ok {
		return v.(*Quote), true
	}

	return nil, false
}

// Put stores a quote in both caches
func (hc *HybridCache) Put(q *Quote) {
	hc.ring.Put(q)                 // Always update ring cache
	hc.fallback.Store(q.Symbol, q) // Keep complete data in fallback
}

// Stats returns cache statistics
func (hc *HybridCache) Stats() (ringHits, fallbackHits uint64, hitRate float64) {
	hits := hc.hits.Load()
	fallbacks := hc.fallbacks.Load()
	total := hits + fallbacks

	if total == 0 {
		return hits, fallbacks, 0
	}

	return hits, fallbacks, float64(hits) / float64(total) * 100
}

// Warm pre-faults the ring cache memory
func (hc *HybridCache) Warm() {
	hc.ring.Warm()
}

// Delete removes a quote from both caches
func (hc *HybridCache) Delete(symbol string) {
	// Note: RingCache doesn't support deletion by design
	// Only remove from fallback
	hc.fallback.Delete(symbol)
}

// Range iterates over all quotes in fallback (complete dataset)
func (hc *HybridCache) Range(f func(symbol string, quote *Quote) bool) {
	hc.fallback.Range(func(key, value interface{}) bool {
		return f(key.(string), value.(*Quote))
	})
}
