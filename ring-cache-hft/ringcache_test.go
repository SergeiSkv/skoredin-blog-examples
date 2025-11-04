package ringcache

import (
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestRingCache_BasicOperations(t *testing.T) {
	rc := New(8) // 256 entries

	// Test Put and Get
	key := uint64(12345)
	value := 42
	ptr := unsafe.Pointer(&value)

	rc.Put(key, ptr)

	retrieved, ok := rc.Get(key)
	if !ok {
		t.Fatal("Expected to find key in cache")
	}

	if retrieved != ptr {
		t.Errorf("Expected pointer %v, got %v", ptr, retrieved)
	}

	retrievedValue := *(*int)(retrieved)
	if retrievedValue != value {
		t.Errorf("Expected value %d, got %d", value, retrievedValue)
	}
}

func TestRingCache_MissOnNonExistentKey(t *testing.T) {
	rc := New(8)

	_, ok := rc.Get(99999)
	if ok {
		t.Error("Expected miss on non-existent key")
	}

	hits, misses := rc.Stats()
	if hits != 0 {
		t.Errorf("Expected 0 hits, got %d", hits)
	}
	if misses != 1 {
		t.Errorf("Expected 1 miss, got %d", misses)
	}
}

func TestRingCache_Collision(t *testing.T) {
	rc := New(3) // 8 entries

	// These keys will collide if they hash to same index
	value1 := 1
	value2 := 2

	key1 := uint64(0) // Will map to index 0
	key2 := uint64(8) // Will also map to index 0 (8 & 7 = 0)

	rc.Put(key1, unsafe.Pointer(&value1))
	rc.Put(key2, unsafe.Pointer(&value2))

	// key1 should be overwritten by key2
	_, ok := rc.Get(key1)
	if ok {
		t.Error("Expected key1 to be overwritten by collision")
	}

	retrieved, ok := rc.Get(key2)
	if !ok {
		t.Fatal("Expected to find key2")
	}

	retrievedValue := *(*int)(retrieved)
	if retrievedValue != value2 {
		t.Errorf("Expected value %d, got %d", value2, retrievedValue)
	}
}

func TestRingCache_ConcurrentAccess(t *testing.T) {
	rc := New(10) // 1024 entries

	const numGoroutines = 100
	const numOperations = 1000

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	// Concurrent writes and reads
	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()

			for j := 0; j < numOperations; j++ {
				key := uint64(id*numOperations + j)
				value := id*numOperations + j
				ptr := unsafe.Pointer(&value)

				rc.Put(key, ptr)

				// Immediate read back
				if retrieved, ok := rc.Get(key); ok {
					retrievedValue := *(*int)(retrieved)
					if retrievedValue != value {
						t.Errorf("Value mismatch: expected %d, got %d", value, retrievedValue)
					}
				}
			}
		}(i)
	}

	wg.Wait()

	hits, misses := rc.Stats()
	t.Logf("Hits: %d, Misses: %d, Hit rate: %.2f%%",
		hits, misses, float64(hits)/float64(hits+misses)*100)
}

func TestRingCache_GetWithRetry(t *testing.T) {
	rc := New(8)

	key := uint64(123)
	value := 456
	ptr := unsafe.Pointer(&value)

	rc.Put(key, ptr)

	retrieved, ok := rc.GetWithRetry(key, 3)
	if !ok {
		t.Fatal("Expected to find key with retry")
	}

	retrievedValue := *(*int)(retrieved)
	if retrievedValue != value {
		t.Errorf("Expected value %d, got %d", value, retrievedValue)
	}
}

func TestRingCache_Warm(t *testing.T) {
	rc := New(10)

	// Should not panic
	rc.Warm()

	// Verify all entries are initialized
	for i := range rc.entries {
		version := atomic.LoadUint64(&rc.entries[i].version)
		if version != 0 {
			t.Errorf("Entry %d version should be 0, got %d", i, version)
		}
	}
}

func TestRingCache_PowerOf2Sizing(t *testing.T) {
	testCases := []struct {
		power    uint
		expected uint64
	}{
		{0, 1},
		{1, 2},
		{8, 256},
		{10, 1024},
		{16, 65536},
	}

	for _, tc := range testCases {
		rc := New(tc.power)
		if rc.size != tc.expected {
			t.Errorf("Power %d: expected size %d, got %d", tc.power, tc.expected, rc.size)
		}
		if rc.mask != tc.expected-1 {
			t.Errorf("Power %d: expected mask %d, got %d", tc.power, tc.expected-1, rc.mask)
		}
	}
}
