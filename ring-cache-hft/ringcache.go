package ringcache

import (
	"sync/atomic"
	"unsafe"
)

// Entry represents a single cache entry
type Entry struct {
	// Key stored as uint64 for faster comparison
	// Use hash of a string key for symbol lookups
	key uint64

	// Value stored as unsafe.Pointer for zero-cost generics
	value unsafe.Pointer

	// Version for optimistic locking (CAS)
	version uint64

	// Padding to prevent false sharing (64-byte cache line)
	_ [40]byte
}

// RingCache is a lock-free circular buffer cache
type RingCache struct {
	// Size must be power of 2 for fast modulo
	size uint64
	mask uint64 // size - 1, for bitwise AND instead of modulo

	// Pre-allocated ring buffer
	entries []Entry

	// Statistics (separate cache line)
	_      [56]byte
	hits   uint64
	misses uint64
}

// New creates a ring cache with size as power of 2
func New(sizePowerOf2 uint) *RingCache {
	size := uint64(1) << sizePowerOf2 // 2^n

	return &RingCache{
		size:    size,
		mask:    size - 1,
		entries: make([]Entry, size),
	}
}

// Put stores a value in the cache (lock-free)
func (rc *RingCache) Put(key uint64, value unsafe.Pointer) {
	idx := key & rc.mask // Fast modulo: key % size

	entry := &rc.entries[idx]

	// Increment version for optimistic concurrency control
	version := atomic.AddUint64(&entry.version, 1)

	// Memory barrier: ensure version update visible before writes
	atomic.StoreUint64(&entry.key, key)
	atomic.StorePointer(&entry.value, value)

	// Final version increment signals write complete
	atomic.AddUint64(&entry.version, 1)

	_ = version // Used by readers for consistency check
}

// Get retrieves a value from cache (lock-free)
func (rc *RingCache) Get(key uint64) (unsafe.Pointer, bool) {
	idx := key & rc.mask

	entry := &rc.entries[idx]

	// Optimistic read: check a version before and after
	versionBefore := atomic.LoadUint64(&entry.version)

	// Version must be even (not mid-write)
	if versionBefore&1 != 0 {
		atomic.AddUint64(&rc.misses, 1)
		return nil, false
	}

	// Read key and value
	storedKey := atomic.LoadUint64(&entry.key)
	value := atomic.LoadPointer(&entry.value)

	// Check version hasn't changed
	versionAfter := atomic.LoadUint64(&entry.version)

	if versionBefore != versionAfter {
		// Write happened during read, retry or fail
		atomic.AddUint64(&rc.misses, 1)
		return nil, false
	}

	// Verify key matches
	if storedKey != key {
		atomic.AddUint64(&rc.misses, 1)
		return nil, false
	}

	atomic.AddUint64(&rc.hits, 1)
	return value, true
}

// GetWithRetry attempts multiple reads if a version changes
func (rc *RingCache) GetWithRetry(key uint64, maxRetries int) (unsafe.Pointer, bool) {
	for i := 0; i < maxRetries; i++ {
		if value, ok := rc.Get(key); ok {
			return value, true
		}
	}
	return nil, false
}

// Stats return cache hit/miss statistics
func (rc *RingCache) Stats() (hits, misses uint64) {
	return atomic.LoadUint64(&rc.hits), atomic.LoadUint64(&rc.misses)
}

// Warm pre-faults all pages to avoid page faults in a hot path
func (rc *RingCache) Warm() {
	for i := range rc.entries {
		// Touch each entry to load into physical memory
		atomic.StoreUint64(&rc.entries[i].version, 0)
	}

	// Optional: Use mlock to prevent swapping (requires CAP_IPC_LOCK)
	// syscall.Mlock(unsafe.Pointer(&rc.entries[0]), len(rc.entries)*64)
}
