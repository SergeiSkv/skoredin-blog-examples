package ringcache

import (
	"testing"
	"unsafe"
)

func TestCacheMetrics_HitRate(t *testing.T) {
	cm := &CacheMetrics{}

	// Record 80 hits and 20 misses
	for i := 0; i < 80; i++ {
		cm.RecordHit()
	}
	for i := 0; i < 20; i++ {
		cm.RecordMiss()
	}

	hitRate := cm.HitRate()
	expectedRate := 80.0

	if hitRate != expectedRate {
		t.Errorf("Expected hit rate %.2f%%, got %.2f%%", expectedRate, hitRate)
	}

	stats := cm.Stats()
	if stats.Hits != 80 {
		t.Errorf("Expected 80 hits, got %d", stats.Hits)
	}
	if stats.Misses != 20 {
		t.Errorf("Expected 20 misses, got %d", stats.Misses)
	}
}

func TestCacheMetrics_CollisionRate(t *testing.T) {
	cm := &CacheMetrics{}

	cm.RecordHit()
	cm.RecordHit()
	cm.RecordMiss()
	cm.RecordCollision()

	collisionRate := cm.CollisionRate()
	// 1 collision out of 3 total operations = 33.33%
	expectedRate := float64(1) / float64(3) * 100

	if collisionRate != expectedRate {
		t.Errorf("Expected collision rate %.2f%%, got %.2f%%", expectedRate, collisionRate)
	}
}

func TestCacheMetrics_Latency(t *testing.T) {
	cm := &CacheMetrics{}

	// Record latencies in different buckets
	cm.RecordLatency(50)   // Bucket 0 (0-100ns)
	cm.RecordLatency(150)  // Bucket 1 (100-200ns)
	cm.RecordLatency(250)  // Bucket 2 (200-300ns)
	cm.RecordLatency(5000) // Bucket 9 (>900ns)

	stats := cm.Stats()

	if stats.LatencyHistogram[0] != 1 {
		t.Errorf("Expected 1 entry in bucket 0, got %d", stats.LatencyHistogram[0])
	}
	if stats.LatencyHistogram[1] != 1 {
		t.Errorf("Expected 1 entry in bucket 1, got %d", stats.LatencyHistogram[1])
	}
	if stats.LatencyHistogram[2] != 1 {
		t.Errorf("Expected 1 entry in bucket 2, got %d", stats.LatencyHistogram[2])
	}
	if stats.LatencyHistogram[9] != 1 {
		t.Errorf("Expected 1 entry in bucket 9, got %d", stats.LatencyHistogram[9])
	}
}

func TestCacheMetrics_Reset(t *testing.T) {
	cm := &CacheMetrics{}

	cm.RecordHit()
	cm.RecordMiss()
	cm.RecordCollision()
	cm.RecordLatency(100)

	cm.Reset()

	stats := cm.Stats()
	if stats.Hits != 0 {
		t.Errorf("Expected 0 hits after reset, got %d", stats.Hits)
	}
	if stats.Misses != 0 {
		t.Errorf("Expected 0 misses after reset, got %d", stats.Misses)
	}
	if stats.Collisions != 0 {
		t.Errorf("Expected 0 collisions after reset, got %d", stats.Collisions)
	}
}

func TestMonitoredRingCache_Operations(t *testing.T) {
	mrc := NewMonitoredRingCache(8)

	key := uint64(12345)
	value := 42
	ptr := unsafe.Pointer(&value)

	// Test Put
	mrc.Put(key, ptr)

	// Test Get (hit)
	retrieved, ok := mrc.Get(key)
	if !ok {
		t.Fatal("Expected to find key")
	}
	if retrieved != ptr {
		t.Errorf("Expected pointer %v, got %v", ptr, retrieved)
	}

	// Test Get (miss)
	_, ok = mrc.Get(99999)
	if ok {
		t.Error("Expected miss on non-existent key")
	}

	// Check metrics
	stats := mrc.Metrics().Stats()
	if stats.Hits != 1 {
		t.Errorf("Expected 1 hit, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Errorf("Expected 1 miss, got %d", stats.Misses)
	}

	hitRate := mrc.Metrics().HitRate()
	if hitRate != 50.0 {
		t.Errorf("Expected 50%% hit rate, got %.2f%%", hitRate)
	}

	t.Logf("Latency histogram: %v", stats.LatencyHistogram)
}

func TestMonitoredRingCache_CollisionAnalysis(t *testing.T) {
	mrc := NewMonitoredRingCache(3) // 8 entries

	// Fill cache with values
	for i := uint64(0); i < 6; i++ {
		value := int(i)
		mrc.Put(i, unsafe.Pointer(&value))
	}

	analysis := mrc.AnalyzeCollisions()

	t.Logf("Collision Analysis:")
	t.Logf("  Size: %d", analysis.Size)
	t.Logf("  Occupied: %d", analysis.Occupied)
	t.Logf("  Load Factor: %.2f%%", analysis.LoadFactor)
	t.Logf("  Warning: %v", analysis.Warning)

	if analysis.Size != 8 {
		t.Errorf("Expected size 8, got %d", analysis.Size)
	}

	// Should have some occupied slots
	if analysis.Occupied == 0 {
		t.Error("Expected some occupied slots")
	}

	// Load factor should be calculated correctly
	expectedLoadFactor := float64(analysis.Occupied) / float64(analysis.Size) * 100
	if analysis.LoadFactor != expectedLoadFactor {
		t.Errorf("Expected load factor %.2f%%, got %.2f%%",
			expectedLoadFactor, analysis.LoadFactor)
	}
}

func TestMonitoredRingCache_HighLoad(t *testing.T) {
	mrc := NewMonitoredRingCache(3) // 8 entries

	// Fill beyond 80% to trigger warning
	for i := uint64(0); i < 8; i++ {
		value := int(i)
		mrc.Put(i, unsafe.Pointer(&value))
	}

	analysis := mrc.AnalyzeCollisions()

	if !analysis.Warning {
		t.Logf("Load factor: %.2f%% (expected warning when >80%%)", analysis.LoadFactor)
	}
}

func BenchmarkMonitoredRingCache_Get(b *testing.B) {
	mrc := NewMonitoredRingCache(16)

	key := uint64(12345)
	value := 42
	mrc.Put(key, unsafe.Pointer(&value))

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		mrc.Get(key)
	}
}
