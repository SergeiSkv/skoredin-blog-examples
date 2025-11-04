package ringcache

import (
	"sync/atomic"
	"time"
	"unsafe"
)

// CacheMetrics tracks cache performance metrics
type CacheMetrics struct {
	hits       atomic.Uint64
	misses     atomic.Uint64
	collisions atomic.Uint64
	retries    atomic.Uint64

	// Latency histogram (low overhead)
	// Buckets: 0-100ns, 100-200ns, ..., 900-1000ns, >1000ns
	latencyBuckets [10]atomic.Uint64
}

// RecordHit records a cache hit
func (cm *CacheMetrics) RecordHit() {
	cm.hits.Add(1)
}

// RecordMiss records a cache miss
func (cm *CacheMetrics) RecordMiss() {
	cm.misses.Add(1)
}

// RecordCollision records a hash collision
func (cm *CacheMetrics) RecordCollision() {
	cm.collisions.Add(1)
}

// RecordRetry records a read retry
func (cm *CacheMetrics) RecordRetry() {
	cm.retries.Add(1)
}

// RecordLatency records operation latency in nanoseconds
func (cm *CacheMetrics) RecordLatency(ns int64) {
	bucket := ns / 100
	if bucket >= 10 {
		bucket = 9
	}
	cm.latencyBuckets[bucket].Add(1)
}

// HitRate returns the cache hit rate as a percentage
func (cm *CacheMetrics) HitRate() float64 {
	hits := cm.hits.Load()
	misses := cm.misses.Load()
	total := hits + misses
	if total == 0 {
		return 0
	}
	return float64(hits) / float64(total) * 100
}

// CollisionRate returns collision rate as a percentage
func (cm *CacheMetrics) CollisionRate() float64 {
	collisions := cm.collisions.Load()
	total := cm.hits.Load() + cm.misses.Load()
	if total == 0 {
		return 0
	}
	return float64(collisions) / float64(total) * 100
}

// Stats returns current metrics snapshot
func (cm *CacheMetrics) Stats() MetricsSnapshot {
	snapshot := MetricsSnapshot{
		Hits:       cm.hits.Load(),
		Misses:     cm.misses.Load(),
		Collisions: cm.collisions.Load(),
		Retries:    cm.retries.Load(),
		HitRate:    cm.HitRate(),
	}

	// Copy latency histogram
	for i := range cm.latencyBuckets {
		snapshot.LatencyHistogram[i] = cm.latencyBuckets[i].Load()
	}

	return snapshot
}

// Reset resets all metrics to zero
func (cm *CacheMetrics) Reset() {
	cm.hits.Store(0)
	cm.misses.Store(0)
	cm.collisions.Store(0)
	cm.retries.Store(0)
	for i := range cm.latencyBuckets {
		cm.latencyBuckets[i].Store(0)
	}
}

// MetricsSnapshot is a point-in-time snapshot of cache metrics
type MetricsSnapshot struct {
	Hits             uint64
	Misses           uint64
	Collisions       uint64
	Retries          uint64
	HitRate          float64
	LatencyHistogram [10]uint64
}

// MonitoredRingCache wraps RingCache with metrics tracking
type MonitoredRingCache struct {
	cache   *RingCache
	metrics *CacheMetrics
}

// NewMonitoredRingCache creates a monitored ring cache
func NewMonitoredRingCache(sizePowerOf2 uint) *MonitoredRingCache {
	return &MonitoredRingCache{
		cache:   New(sizePowerOf2),
		metrics: &CacheMetrics{},
	}
}

// Get retrieves a value with latency tracking
func (mrc *MonitoredRingCache) Get(key uint64) (unsafe.Pointer, bool) {
	start := time.Now()

	ptr, ok := mrc.cache.Get(key)

	latency := time.Since(start).Nanoseconds()
	mrc.metrics.RecordLatency(latency)

	if ok {
		mrc.metrics.RecordHit()
	} else {
		mrc.metrics.RecordMiss()
	}

	return ptr, ok
}

// Put stores a value with latency tracking
func (mrc *MonitoredRingCache) Put(key uint64, value unsafe.Pointer) {
	start := time.Now()

	mrc.cache.Put(key, value)

	latency := time.Since(start).Nanoseconds()
	mrc.metrics.RecordLatency(latency)
}

// Metrics returns the metrics collector
func (mrc *MonitoredRingCache) Metrics() *CacheMetrics {
	return mrc.metrics
}

// AnalyzeCollisions analyzes cache load and collision potential
func (mrc *MonitoredRingCache) AnalyzeCollisions() CollisionAnalysis {
	occupied := uint64(0)
	for i := range mrc.cache.entries {
		if atomic.LoadUint64(&mrc.cache.entries[i].key) != 0 {
			occupied++
		}
	}

	loadFactor := float64(occupied) / float64(mrc.cache.size) * 100

	return CollisionAnalysis{
		Size:       mrc.cache.size,
		Occupied:   occupied,
		LoadFactor: loadFactor,
		Warning:    loadFactor > 80.0,
	}
}

// CollisionAnalysis provides insights into cache collisions
type CollisionAnalysis struct {
	Size       uint64
	Occupied   uint64
	LoadFactor float64
	Warning    bool // true if load factor > 80%
}
