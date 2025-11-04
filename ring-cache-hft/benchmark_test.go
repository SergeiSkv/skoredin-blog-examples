package ringcache

import (
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

// Global variables to prevent compiler optimizations
var (
	resultPtr unsafe.Pointer
	resultOk  bool
)

//go:noinline
func sink(ptr unsafe.Pointer, ok bool) {
	resultPtr = ptr
	resultOk = ok
}

// Standard map with mutex
type MapCache struct {
	mu   sync.RWMutex
	data map[uint64]unsafe.Pointer
}

func NewMapCache() *MapCache {
	return &MapCache{
		data: make(map[uint64]unsafe.Pointer),
	}
}

func (m *MapCache) Get(key uint64) (unsafe.Pointer, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	return v, ok
}

func (m *MapCache) Put(key uint64, value unsafe.Pointer) {
	m.mu.Lock()
	m.data[key] = value
	m.mu.Unlock()
}

// sync.Map wrapper
type SyncMapCache struct {
	data sync.Map
}

func NewSyncMapCache() *SyncMapCache {
	return &SyncMapCache{}
}

func (m *SyncMapCache) Get(key uint64) (unsafe.Pointer, bool) {
	v, ok := m.data.Load(key)
	if !ok {
		return nil, false
	}
	return v.(unsafe.Pointer), true
}

func (m *SyncMapCache) Put(key uint64, value unsafe.Pointer) {
	m.data.Store(key, value)
}

var randSeed uint64

func init() {
	n := runtime.NumCPU()
	if n < 4 {
		n = 4
	}
	runtime.GOMAXPROCS(n)
}

type benchTarget struct {
	name    string
	prepare func() (storeFn, loadFn)
}

type loadFn func(uint64) (unsafe.Pointer, bool)
type storeFn func(uint64, unsafe.Pointer)

type scenarioRunner func(b *testing.B, kv keyValueSet, load loadFn, store storeFn)

type workloadProfile struct {
	writeEvery int
	hotSpan    int
	hotRatio   int
}

type keyValueSet struct {
	keys []uint64
	vals []int
	ptrs []unsafe.Pointer
}

func newKeyValueSet(size int) keyValueSet {
	keys := make([]uint64, size)
	vals := make([]int, size)
	ptrs := make([]unsafe.Pointer, size)
	for i := 0; i < size; i++ {
		keys[i] = uint64(i)
		vals[i] = i
		ptrs[i] = unsafe.Pointer(&vals[i])
	}
	return keyValueSet{
		keys: keys,
		vals: vals,
		ptrs: ptrs,
	}
}

func newRand() *rand.Rand {
	seed := time.Now().UnixNano() + int64(atomic.AddUint64(&randSeed, 1))
	return rand.New(rand.NewSource(seed))
}

func newRingCacheTarget(name string, sizePow uint) benchTarget {
	return benchTarget{
		name: name,
		prepare: func() (storeFn, loadFn) {
			rc := New(sizePow)
			return rc.Put, rc.Get
		},
	}
}

func newMapCacheTarget(name string) benchTarget {
	return benchTarget{
		name: name,
		prepare: func() (storeFn, loadFn) {
			cache := NewMapCache()
			return cache.Put, cache.Get
		},
	}
}

func newSyncMapTarget(name string) benchTarget {
	return benchTarget{
		name: name,
		prepare: func() (storeFn, loadFn) {
			cache := NewSyncMapCache()
			return cache.Put, cache.Get
		},
	}
}

func prefill(store storeFn, kv keyValueSet) {
	for i, key := range kv.keys {
		store(key, kv.ptrs[i])
	}
}

func runScenario(b *testing.B, keySpace int, targets []benchTarget, runner scenarioRunner) {
	for _, target := range targets {
		target := target
		b.Run(
			target.name, func(b *testing.B) {
				kv := newKeyValueSet(keySpace)
				store, load := target.prepare()
				prefill(store, kv)
				runner(b, kv, load, store)
			},
		)
	}
}

func runSequentialHotKey(b *testing.B, kv keyValueSet, load loadFn, store storeFn) {
	b.Helper()
	_ = store
	b.ReportAllocs()
	b.ResetTimer()
	mask := len(kv.keys) - 1
	for i := 0; i < b.N; i++ {
		key := kv.keys[i&mask]
		ptr, ok := load(key)
		sink(ptr, ok)
	}
}

func runParallelWorkload(b *testing.B, kv keyValueSet, load loadFn, store storeFn, profile workloadProfile) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(
		func(pb *testing.PB) {
			r := newRand()
			n := 0
			for pb.Next() {
				idx := pickIndex(r, kv, profile)
				key := kv.keys[idx]
				if profile.writeEvery > 0 && n%profile.writeEvery == 0 {
					kv.vals[idx] = n
					ptr := kv.ptrs[idx]
					store(key, ptr)
					sink(ptr, true)
				} else {
					ptr, ok := load(key)
					sink(ptr, ok)
				}
				n++
			}
		},
	)
}

func pickIndex(r *rand.Rand, kv keyValueSet, profile workloadProfile) int {
	if profile.hotSpan > 0 && profile.hotRatio > 0 {
		if r.Intn(100) < profile.hotRatio {
			span := profile.hotSpan
			if span > len(kv.keys) {
				span = len(kv.keys)
			}
			return r.Intn(span)
		}
	}
	return r.Intn(len(kv.keys))
}

// Sequential hot key with broader working set
func BenchmarkSequentialHotKey(b *testing.B) {
	const keySpace = 1 << 12
	targets := []benchTarget{
		newRingCacheTarget("RingCache", 12),
		newMapCacheTarget("MapCache"),
		newSyncMapTarget("SyncMap"),
	}
	runScenario(b, keySpace, targets, runSequentialHotKey)
}

// Read-heavy parallel workload (95/5)
func BenchmarkReadHeavyParallel(b *testing.B) {
	scenarios := []struct {
		name     string
		keySpace int
		profile  workloadProfile
		pow      uint
	}{
		{"Spread-95/5", 1 << 16, workloadProfile{writeEvery: 20}, 16},
		{"Hot1K-95/5", 1 << 16, workloadProfile{writeEvery: 20, hotSpan: 1 << 10, hotRatio: 80}, 16},
		{"Hot64-90/10", 1 << 16, workloadProfile{writeEvery: 10, hotSpan: 64, hotRatio: 90}, 16},
		{"Hot64-50/50", 1 << 16, workloadProfile{writeEvery: 2, hotSpan: 64, hotRatio: 95}, 16},
	}
	for _, scenario := range scenarios {
		scenario := scenario
		b.Run(
			scenario.name, func(b *testing.B) {
				customTargets := []benchTarget{
					newRingCacheTarget("RingCache", scenario.pow),
					newMapCacheTarget("MapCache"),
					newSyncMapTarget("SyncMap"),
				}
				runScenario(
					b, scenario.keySpace, customTargets,
					func(b *testing.B, kv keyValueSet, load loadFn, store storeFn) {
						runParallelWorkload(b, kv, load, store, scenario.profile)
					},
				)
			},
		)
	}
}

// Large keyspace with skewed hot set to introduce contention
func BenchmarkLargeKeyspaceContention(b *testing.B) {
	const keySpace = 1 << 20
	profile := workloadProfile{writeEvery: 10, hotSpan: 1 << 12, hotRatio: 85}
	targets := []benchTarget{
		newRingCacheTarget("RingCache", 20),
		newMapCacheTarget("MapCache"),
		newSyncMapTarget("SyncMap"),
	}
	runScenario(
		b, keySpace, targets, func(b *testing.B, kv keyValueSet, load loadFn, store storeFn) {
			runParallelWorkload(b, kv, load, store, profile)
		},
	)
}
