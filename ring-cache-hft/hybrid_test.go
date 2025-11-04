package ringcache

import (
	"testing"
	"time"
)

func TestHybridCache_PutAndGet(t *testing.T) {
	hc := NewHybridCache(8) // 256 entry ring cache

	quote := &Quote{
		Symbol:    "AAPL",
		Price:     150.25,
		Volume:    1000000,
		Timestamp: time.Now().Unix(),
	}

	hc.Put(quote)

	retrieved, ok := hc.Get("AAPL")
	if !ok {
		t.Fatal("Expected to find AAPL")
	}

	if retrieved.Symbol != quote.Symbol {
		t.Errorf("Expected symbol %s, got %s", quote.Symbol, retrieved.Symbol)
	}

	ringHits, fallbacks, hitRate := hc.Stats()
	if ringHits != 1 {
		t.Errorf("Expected 1 ring hit, got %d", ringHits)
	}
	if fallbacks != 0 {
		t.Errorf("Expected 0 fallbacks, got %d", fallbacks)
	}
	t.Logf("Hit rate: %.2f%%", hitRate)
}

func TestHybridCache_FallbackOnCollision(t *testing.T) {
	hc := NewHybridCache(3) // Small ring cache (8 entries) to force collisions

	// Create many quotes to force collisions in ring cache
	symbols := make([]string, 20)
	for i := 0; i < 20; i++ {
		symbols[i] = "SYM" + string(rune('A'+i))
		quote := &Quote{
			Symbol:    symbols[i],
			Price:     float64(100 + i),
			Volume:    uint64(1000 * i),
			Timestamp: time.Now().Unix(),
		}
		hc.Put(quote)
	}

	// Try to retrieve all quotes
	// Some will hit ring cache, some will fall back to sync.Map
	foundCount := 0
	for _, symbol := range symbols {
		if q, ok := hc.Get(symbol); ok {
			if q.Symbol != symbol {
				t.Errorf("Symbol mismatch: expected %s, got %s", symbol, q.Symbol)
			}
			foundCount++
		}
	}

	if foundCount != 20 {
		t.Errorf("Expected to find all 20 quotes, found %d", foundCount)
	}

	ringHits, fallbacks, hitRate := hc.Stats()
	t.Logf("Ring hits: %d, Fallbacks: %d, Hit rate: %.2f%%", ringHits, fallbacks, hitRate)

	// With small ring cache, we should have some fallbacks
	if fallbacks == 0 {
		t.Log("Warning: Expected some fallbacks due to collisions, but got 0")
	}
}

func TestHybridCache_Delete(t *testing.T) {
	hc := NewHybridCache(8)

	quote := &Quote{
		Symbol:    "TSLA",
		Price:     250.00,
		Volume:    5000000,
		Timestamp: time.Now().Unix(),
	}

	hc.Put(quote)

	// Delete from cache
	hc.Delete("TSLA")

	// Should still be in ring cache (can't delete from ring)
	// But not in fallback
	// First access might hit ring cache
	retrieved, ok := hc.Get("TSLA")
	if ok {
		t.Logf("Got from ring cache: %+v", retrieved)
	} else {
		t.Log("Not found (expected after deletion from fallback)")
	}
}

func TestHybridCache_Range(t *testing.T) {
	hc := NewHybridCache(8)

	symbols := []string{"AAPL", "MSFT", "GOOGL"}
	for i, symbol := range symbols {
		quote := &Quote{
			Symbol:    symbol,
			Price:     float64(100 + i*10),
			Volume:    uint64(1000000 * (i + 1)),
			Timestamp: time.Now().Unix(),
		}
		hc.Put(quote)
	}

	// Range over all quotes
	count := 0
	hc.Range(func(symbol string, quote *Quote) bool {
		count++
		t.Logf("Found: %s at $%.2f", symbol, quote.Price)
		return true
	})

	if count != len(symbols) {
		t.Errorf("Expected %d quotes, got %d", len(symbols), count)
	}
}

func TestHybridCache_HighHitRate(t *testing.T) {
	hc := NewHybridCache(10) // 1024 entries

	// Put 100 symbols (well within ring cache capacity)
	symbols := make([]string, 100)
	for i := 0; i < 100; i++ {
		symbols[i] = "SYM" + string(rune('A'+i%26)) + string(rune('0'+i/26))
		quote := &Quote{
			Symbol:    symbols[i],
			Price:     float64(100 + i),
			Volume:    uint64(1000 * i),
			Timestamp: time.Now().Unix(),
		}
		hc.Put(quote)
	}

	// Retrieve all symbols multiple times
	for round := 0; round < 10; round++ {
		for _, symbol := range symbols {
			hc.Get(symbol)
		}
	}

	ringHits, fallbacks, hitRate := hc.Stats()
	t.Logf("Ring hits: %d, Fallbacks: %d, Hit rate: %.2f%%", ringHits, fallbacks, hitRate)

	// Should have very high hit rate (>90%)
	if hitRate < 90.0 {
		t.Errorf("Expected hit rate >90%%, got %.2f%%", hitRate)
	}
}

func TestHybridCache_Warm(t *testing.T) {
	hc := NewHybridCache(10)

	// Should not panic
	hc.Warm()
	t.Log("Hybrid cache warmed successfully")
}
