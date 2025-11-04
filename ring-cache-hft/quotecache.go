package ringcache

import (
	"unsafe"

	"github.com/cespare/xxhash/v2"
)

// Quote represents market data snapshot
type Quote struct {
	Symbol    string
	Price     float64
	Volume    uint64
	Timestamp int64
	BidPrice  float64
	AskPrice  float64
}

// QuoteCache is a type-safe wrapper around RingCache
type QuoteCache struct {
	ring *RingCache
}

// NewQuoteCache creates a new quote cache
func NewQuoteCache(sizePowerOf2 uint) *QuoteCache {
	return &QuoteCache{
		ring: New(sizePowerOf2),
	}
}

// hashString converts symbol to uint64 key
// Uses xxhash - thread-safe and faster than maphash
func hashString(s string) uint64 {
	return xxhash.Sum64String(s)
}

// Put stores a quote
func (qc *QuoteCache) Put(q *Quote) {
	key := hashString(q.Symbol)
	ptr := unsafe.Pointer(q)
	qc.ring.Put(key, ptr)
}

// Get retrieves a quote
func (qc *QuoteCache) Get(symbol string) (*Quote, bool) {
	key := hashString(symbol)
	ptr, ok := qc.ring.Get(key)
	if !ok {
		return nil, false
	}
	return (*Quote)(ptr), true
}

// GetWithRetry for high-contention scenarios
func (qc *QuoteCache) GetWithRetry(symbol string, maxRetries int) (*Quote, bool) {
	key := hashString(symbol)
	ptr, ok := qc.ring.GetWithRetry(key, maxRetries)
	if !ok {
		return nil, false
	}
	return (*Quote)(ptr), true
}

// Stats returns cache statistics
func (qc *QuoteCache) Stats() (hits, misses uint64) {
	return qc.ring.Stats()
}

// Warm pre-faults memory pages
func (qc *QuoteCache) Warm() {
	qc.ring.Warm()
}
