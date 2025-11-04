package ringcache

import (
	"sync"
	"testing"
	"time"
)

func TestQuoteCache_PutAndGet(t *testing.T) {
	qc := NewQuoteCache(8) // 256 entries

	quote := &Quote{
		Symbol:    "AAPL",
		Price:     150.25,
		Volume:    1000000,
		Timestamp: time.Now().Unix(),
		BidPrice:  150.24,
		AskPrice:  150.26,
	}

	qc.Put(quote)

	retrieved, ok := qc.Get("AAPL")
	if !ok {
		t.Fatal("Expected to find AAPL quote")
	}

	if retrieved.Symbol != quote.Symbol {
		t.Errorf("Expected symbol %s, got %s", quote.Symbol, retrieved.Symbol)
	}
	if retrieved.Price != quote.Price {
		t.Errorf("Expected price %.2f, got %.2f", quote.Price, retrieved.Price)
	}
	if retrieved.Volume != quote.Volume {
		t.Errorf("Expected volume %d, got %d", quote.Volume, retrieved.Volume)
	}
}

func TestQuoteCache_MissOnNonExistent(t *testing.T) {
	qc := NewQuoteCache(8)

	_, ok := qc.Get("NONEXISTENT")
	if ok {
		t.Error("Expected miss on non-existent symbol")
	}

	hits, misses := qc.Stats()
	if hits != 0 {
		t.Errorf("Expected 0 hits, got %d", hits)
	}
	if misses != 1 {
		t.Errorf("Expected 1 miss, got %d", misses)
	}
}

func TestQuoteCache_MultipleSymbols(t *testing.T) {
	qc := NewQuoteCache(10) // 1024 entries

	symbols := []string{"AAPL", "MSFT", "GOOGL", "AMZN", "TSLA"}

	// Put quotes for all symbols
	for i, symbol := range symbols {
		quote := &Quote{
			Symbol:    symbol,
			Price:     float64(100 + i),
			Volume:    uint64(1000000 * (i + 1)),
			Timestamp: time.Now().Unix(),
		}
		qc.Put(quote)
	}

	// Retrieve and verify all quotes
	for i, symbol := range symbols {
		quote, ok := qc.Get(symbol)
		if !ok {
			t.Fatalf("Expected to find quote for %s", symbol)
		}
		if quote.Symbol != symbol {
			t.Errorf("Expected symbol %s, got %s", symbol, quote.Symbol)
		}
		expectedPrice := float64(100 + i)
		if quote.Price != expectedPrice {
			t.Errorf("Expected price %.2f, got %.2f", expectedPrice, quote.Price)
		}
	}
}

func TestQuoteCache_ConcurrentAccess(t *testing.T) {
	qc := NewQuoteCache(12) // 4096 entries

	const numGoroutines = 50
	const numSymbols = 100

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	// Concurrent writers
	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()

			for j := 0; j < numSymbols; j++ {
				symbol := "SYM" + string(rune('A'+j%26)) + string(rune('0'+j/26))
				quote := &Quote{
					Symbol:    symbol,
					Price:     float64(id*100 + j),
					Volume:    uint64(id*1000 + j),
					Timestamp: time.Now().Unix(),
				}
				qc.Put(quote)
			}
		}(i)
	}

	wg.Wait()

	hits, misses := qc.Stats()
	t.Logf("Concurrent test - Hits: %d, Misses: %d", hits, misses)
}

func TestQuoteCache_GetWithRetry(t *testing.T) {
	qc := NewQuoteCache(8)

	quote := &Quote{
		Symbol:    "TSLA",
		Price:     250.00,
		Volume:    5000000,
		Timestamp: time.Now().Unix(),
	}

	qc.Put(quote)

	retrieved, ok := qc.GetWithRetry("TSLA", 3)
	if !ok {
		t.Fatal("Expected to find TSLA with retry")
	}

	if retrieved.Symbol != quote.Symbol {
		t.Errorf("Expected symbol %s, got %s", quote.Symbol, retrieved.Symbol)
	}
}

func TestQuoteCache_UpdateExisting(t *testing.T) {
	qc := NewQuoteCache(8)

	// Put initial quote
	quote1 := &Quote{
		Symbol:    "AAPL",
		Price:     150.00,
		Volume:    1000000,
		Timestamp: time.Now().Unix(),
	}
	qc.Put(quote1)

	// Update with new quote
	quote2 := &Quote{
		Symbol:    "AAPL",
		Price:     151.50,
		Volume:    1500000,
		Timestamp: time.Now().Unix(),
	}
	qc.Put(quote2)

	// Should get the updated quote
	retrieved, ok := qc.Get("AAPL")
	if !ok {
		t.Fatal("Expected to find AAPL")
	}

	if retrieved.Price != quote2.Price {
		t.Errorf("Expected updated price %.2f, got %.2f", quote2.Price, retrieved.Price)
	}
	if retrieved.Volume != quote2.Volume {
		t.Errorf("Expected updated volume %d, got %d", quote2.Volume, retrieved.Volume)
	}
}
