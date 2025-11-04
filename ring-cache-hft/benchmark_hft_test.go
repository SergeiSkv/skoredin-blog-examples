package ringcache

import (
	"sync/atomic"
	"testing"
	"unsafe"
)

// BenchmarkSingleHotKey simulates HFT scenario - all threads reading same key
// This represents the extreme case: price update for AAPL, everyone reads it
func BenchmarkSingleHotKey(b *testing.B) {
	const testKey = uint64(42)
	testValue := unsafe.Pointer(new(int))

	b.Run("RingCache", func(b *testing.B) {
		rc := New(16)
		rc.Put(testKey, testValue)

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ptr, ok := rc.Get(testKey)
				sink(ptr, ok)
			}
		})
	})

	b.Run("MapCache", func(b *testing.B) {
		mc := NewMapCache()
		mc.Put(testKey, testValue)

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ptr, ok := mc.Get(testKey)
				sink(ptr, ok)
			}
		})
	})

	b.Run("SyncMap", func(b *testing.B) {
		sm := NewSyncMapCache()
		sm.Put(testKey, testValue)

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ptr, ok := sm.Get(testKey)
				sink(ptr, ok)
			}
		})
	})
}

// BenchmarkFewHotKeys simulates 10 hot symbols (FAANG + others)
func BenchmarkFewHotKeys(b *testing.B) {
	const numHotKeys = 10
	testValues := make([]unsafe.Pointer, numHotKeys)
	for i := 0; i < numHotKeys; i++ {
		val := new(int)
		*val = i
		testValues[i] = unsafe.Pointer(val)
	}

	b.Run("RingCache", func(b *testing.B) {
		rc := New(16)
		for i := uint64(0); i < numHotKeys; i++ {
			rc.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				key := atomic.AddUint64(&counter, 1) % numHotKeys
				ptr, ok := rc.Get(key)
				sink(ptr, ok)
			}
		})
	})

	b.Run("MapCache", func(b *testing.B) {
		mc := NewMapCache()
		for i := uint64(0); i < numHotKeys; i++ {
			mc.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				key := atomic.AddUint64(&counter, 1) % numHotKeys
				ptr, ok := mc.Get(key)
				sink(ptr, ok)
			}
		})
	})

	b.Run("SyncMap", func(b *testing.B) {
		sm := NewSyncMapCache()
		for i := uint64(0); i < numHotKeys; i++ {
			sm.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				key := atomic.AddUint64(&counter, 1) % numHotKeys
				ptr, ok := sm.Get(key)
				sink(ptr, ok)
			}
		})
	})
}

// BenchmarkRealisticHFT combines reads and occasional writes
// 99% reads, 1% writes on hot keys
func BenchmarkRealisticHFT(b *testing.B) {
	const numKeys = 100
	testValues := make([]unsafe.Pointer, numKeys)
	for i := 0; i < numKeys; i++ {
		val := new(int)
		*val = i
		testValues[i] = unsafe.Pointer(val)
	}

	b.Run("RingCache", func(b *testing.B) {
		rc := New(16)
		for i := uint64(0); i < numKeys; i++ {
			rc.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				c := atomic.AddUint64(&counter, 1)
				key := c % numKeys

				// 1% writes
				if c%100 == 0 {
					rc.Put(key, testValues[key])
				} else {
					ptr, ok := rc.Get(key)
					sink(ptr, ok)
				}
			}
		})
	})

	b.Run("MapCache", func(b *testing.B) {
		mc := NewMapCache()
		for i := uint64(0); i < numKeys; i++ {
			mc.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				c := atomic.AddUint64(&counter, 1)
				key := c % numKeys

				if c%100 == 0 {
					mc.Put(key, testValues[key])
				} else {
					ptr, ok := mc.Get(key)
					sink(ptr, ok)
				}
			}
		})
	})

	b.Run("SyncMap", func(b *testing.B) {
		sm := NewSyncMapCache()
		for i := uint64(0); i < numKeys; i++ {
			sm.Put(i, testValues[i])
		}

		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var counter uint64
			for pb.Next() {
				c := atomic.AddUint64(&counter, 1)
				key := c % numKeys

				if c%100 == 0 {
					sm.Put(key, testValues[key])
				} else {
					ptr, ok := sm.Get(key)
					sink(ptr, ok)
				}
			}
		})
	})
}
