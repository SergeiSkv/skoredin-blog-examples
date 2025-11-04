# Ring Cache for High-Frequency Trading in Go

[![Go Version](https://img.shields.io/badge/Go-1.19%2B-00ADD8?logo=go)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

This repository contains all code examples from the article **"Ring Cache for High-Frequency Trading in Go: Microsecond-Level Data Access"**.

## 📚 Article

Read the full article at: [https://skoredin.pro/blog/golang/ring-cache-hft.html](https://skoredin.pro/blog/golang/ring-cache-hft.html)

## 🎯 What's Inside

This package demonstrates how to implement a lock-free ring cache (circular buffer) in Go that achieves sub-microsecond latency for market data access in high-frequency trading systems.

### Key Features

- **Lock-free implementation** using atomic operations and optimistic versioning
- **O(1) lookup time** with predictable performance
- **Zero allocations** in hot path - pre-allocated ring buffer
- **Cache line alignment** to prevent false sharing (64-byte padding)
- **Thread-safe** using xxhash for concurrent string hashing
- **Type-safe wrappers** for market quote storage
- **Production-ready hybrid cache** with fallback to sync.Map
- **Comprehensive metrics** for monitoring and debugging

## 📁 Files Overview

### Core Implementation

- **`ringcache.go`** - Lock-free ring cache implementation with optimistic concurrency control
- **`ringcache_test.go`** - Unit tests for ring cache including concurrent access patterns

### Type-Safe Wrapper

- **`quotecache.go`** - Type-safe wrapper for market quotes using xxhash for key mapping (thread-safe)
- **`quotecache_test.go`** - Tests for quote cache with real-world trading scenarios

### Performance Benchmarks

- **`benchmark_test.go`** - Comprehensive benchmarks comparing ring cache, sync.Map, and map+RWMutex
- **`benchmark_hft_test.go`** - HFT-specific benchmarks (extreme contention, hot keys, realistic workloads)
- **`BENCHMARK_RESULTS.md`** - Detailed analysis of performance results on different architectures

### Production Features

- **`hybrid.go`** - Production hybrid cache combining ring cache (fast path) with sync.Map (complete data)
- **`hybrid_test.go`** - Tests for hybrid cache including collision handling and fallback behavior

### Monitoring & Debugging

- **`metrics.go`** - Metrics collection for hit rate, latency histograms, and collision analysis
- **`metrics_test.go`** - Tests for metrics tracking and monitoring capabilities

### Documentation

- **`CHANGES.md`** - Recent changes and bug fixes (including race condition fix)
- **`BENCHMARK_RESULTS.md`** - Detailed benchmark analysis and interpretation

## 🚀 Quick Start

### Installation

```bash
go get github.com/SergeiSkv/skoredin-blog-examples/ring-cache-hft
```

### Basic Usage

```go
package main

import (
    "fmt"
    "time"
    ringcache "github.com/SergeiSkv/skoredin-blog-examples/ring-cache-hft"
)

func main() {
    // Create a quote cache with 2^10 = 1024 entries
    qc := ringcache.NewQuoteCache(10)

    // Put a quote
    quote := &ringcache.Quote{
        Symbol:    "AAPL",
        Price:     150.25,
        Volume:    1000000,
        Timestamp: time.Now().Unix(),
        BidPrice:  150.24,
        AskPrice:  150.26,
    }
    qc.Put(quote)

    // Get the quote
    if retrieved, ok := qc.Get("AAPL"); ok {
        fmt.Printf("AAPL: $%.2f\n", retrieved.Price)
    }
}
```

### Production Usage (Hybrid Cache)

```go
package main

import (
    "fmt"
    ringcache "github.com/SergeiSkv/skoredin-blog-examples/ring-cache-hft"
)

func main() {
    // Create hybrid cache with ring cache (fast) + sync.Map (complete)
    hc := ringcache.NewHybridCache(11) // 2^11 = 2048 entries

    // Pre-warm memory pages
    hc.Warm()

    // Put and get quotes with automatic fallback
    hc.Put(quote)

    if q, ok := hc.Get("AAPL"); ok {
        // Fast path (ring cache) hit rate: ~99.7%
        // Fallback (sync.Map) hit rate: ~0.3%
        fmt.Printf("Got quote: %+v\n", q)
    }

    // Check statistics
    ringHits, fallbacks, hitRate := hc.Stats()
    fmt.Printf("Ring hits: %d, Fallbacks: %d, Hit rate: %.2f%%\n",
        ringHits, fallbacks, hitRate)
}
```

## 🧪 Running Tests

### Run all tests with race detector

```bash
go test -race -v
```

### Run benchmarks

```bash
# All benchmarks
go test -bench=. -benchmem -benchtime=3s

# HFT-specific benchmarks
go test -bench='BenchmarkSingleHotKey|BenchmarkFewHotKeys|BenchmarkRealisticHFT' -benchmem -benchtime=3s

# Sequential and parallel workloads
go test -bench=BenchmarkSequentialHotKey -benchmem -benchtime=3s
go test -bench=BenchmarkReadHeavyParallel -benchmem -benchtime=3s
```

### Benchmark Results (Apple M3 Max, Go 1.25)

```
Single-threaded (sequential hot key):
RingCache:    3.4 ns/op    ✓ FASTEST
MapCache:    10.0 ns/op    (3.0x slower)
SyncMap:     20.2 ns/op    (6.0x slower)

Concurrent - Single hot key (extreme contention):
SyncMap:     10.5 ns/op    ✓ FASTEST (7x faster than ring cache!)
RingCache:   72.3 ns/op
MapCache:   118.1 ns/op

Concurrent - Realistic HFT (100 keys, 99% reads, 1% writes):
RingCache:   17.2 ns/op    ✓ FASTEST
MapCache:    40.9 ns/op    (2.4x slower)
SyncMap:     45.7 ns/op    (2.7x slower)
```

**⚠️ IMPORTANT**: Results vary significantly by CPU architecture (ARM vs x86), cache topology, and workload pattern. Always benchmark for your specific use case. See `BENCHMARK_RESULTS.md` for detailed analysis.

## 🔬 Key Concepts Demonstrated

### 1. Lock-Free Concurrency

The ring cache uses optimistic versioning instead of locks:

```go
// Writer increments version twice (odd = writing, even = stable)
version = atomic.AddUint64(&entry.version, 1)  // Odd (writing)
atomic.StoreUint64(&entry.key, key)
atomic.StorePointer(&entry.value, value)
atomic.AddUint64(&entry.version, 1)  // Even (stable)

// Reader checks version before and after
versionBefore := atomic.LoadUint64(&entry.version)
if versionBefore&1 != 0 {
    return nil, false  // Write in progress
}
// Read data...
versionAfter := atomic.LoadUint64(&entry.version)
if versionBefore != versionAfter {
    return nil, false  // Concurrent write detected
}
```

### 2. Power-of-2 Sizing for Fast Modulo

```go
// SLOW: Division operation (~10-20 cycles)
index := hash(key) % size

// FAST: Bitwise AND (1 cycle, when size is power of 2)
index := hash(key) & (size - 1)
```

### 3. Cache Line Padding

```go
type Entry struct {
    key     uint64          // 8 bytes
    value   unsafe.Pointer  // 8 bytes
    version uint64          // 8 bytes
    _ [40]byte              // Padding to 64 bytes (cache line size)
}

// Result: 5x speedup in concurrent scenarios
```

### 4. Thread-Safe Hashing

```go
// Uses xxhash.Sum64String() - stateless, thread-safe
// Avoids maphash.Hash which requires synchronization (sync.Pool)
func hashString(s string) uint64 {
    return xxhash.Sum64String(s)
}
```

## ⚠️ Trade-offs and When to Use

### Ring Cache wins when:

✅ Large key space (500+ keys)
✅ Mixed read/write workload (not read-only)
✅ Need predictable worst-case latency
✅ Can tolerate occasional collisions
✅ Zero allocations required

### sync.Map wins when:

✅ Small hot set (<100 keys)
✅ Read-heavy workload (>99% reads)
✅ High contention on few keys
✅ Need collision-free guarantees

### map + RWMutex when:

✅ Low concurrency
✅ Simple use case
✅ Don't need sub-microsecond latency

**Rule of thumb**: Start with sync.Map. Switch to ring cache if profiling shows it's a bottleneck AND you have strict latency requirements with a large, predictable keyspace.

## 🏭 Production Deployment

### Sizing Strategy

```go
const (
    numSymbols      = 500      // Actively traded symbols
    collisionSafety = 4        // 4x over-provisioning
    targetSize      = 500 * 4  // 2000 entries
)

// Round up to power of 2: 2000 → 2048 (2^11)
cache := NewQuoteCache(11)

// Memory: 2048 entries * 64 bytes = 128KB (fits in L2 cache)
```

### Collision Management

With 2048 entries and 500 symbols:
- Load factor: ~24.4%
- Expected collisions: ~6% of entries
- Hybrid cache provides fallback for collisions
- Production hit rate: 99.7%

## 🐛 Recent Fixes

### Critical: Race Condition Fixed (2025-11-04)

**Issue**: `maphash.Hash` was used as a struct field, causing data races in concurrent access.

**Fix**: Replaced with `xxhash.Sum64String()` which is stateless and thread-safe.

```diff
- import "hash/maphash"
+ import "github.com/cespare/xxhash/v2"

- type QuoteCache struct {
-     ring   *RingCache
-     hasher maphash.Hash  // ← RACE CONDITION
- }
+ type QuoteCache struct {
+     ring *RingCache
+ }

- func (qc *QuoteCache) hashString(s string) uint64 {
-     qc.hasher.Reset()
-     qc.hasher.WriteString(s)
-     return qc.hasher.Sum64()
- }
+ func hashString(s string) uint64 {
+     return xxhash.Sum64String(s)  // Thread-safe
+ }
```

See `CHANGES.md` for complete list of changes and fixes.

## 📖 Related Resources

- [Main article on skoredin.pro](https://skoredin.pro/blog/golang/ring-cache-hft.html)
- [BENCHMARK_RESULTS.md](./BENCHMARK_RESULTS.md) - Detailed performance analysis
- [CHANGES.md](./CHANGES.md) - Recent changes and bug fixes
- Related topics: lock-free data structures, high-frequency trading, Go performance optimization

## 🤝 Contributing

This is example code from a blog article. For issues or questions:
1. Check `BENCHMARK_RESULTS.md` for performance interpretation
2. Check `CHANGES.md` for recent fixes
3. Refer to the [main article](https://skoredin.pro/blog/golang/ring-cache-hft.html)
4. Open an issue on GitHub

## 📝 License

MIT License - see [LICENSE](LICENSE) file for details.

Example code for educational purposes. Use at your own risk in production.

## 👤 Author

**Serge Skoredin**
- Website: [skoredin.pro](https://skoredin.pro)
- LinkedIn: [sergei-skoredin](https://linkedin.com/in/sergei-skoredin/)
- GitHub: [SergeiSkv](https://github.com/SergeiSkv)

---

💡 **Key Takeaway**: Ring cache isn't about being "always faster" — it's about predictability and control. sync.Map might be faster for read-heavy workloads, but ring cache gives you guaranteed worst-case bounds, zero GC pauses, and consistent performance across access patterns.

**Remember**: Always benchmark your specific workload on your target hardware. These results were measured on ARM (Apple M3 Max) and will differ on x86 servers.
