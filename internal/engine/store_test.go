package engine

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

//go:noinline
func BenchmarkFiles(b *testing.B) {
	store := New()

	key := []byte("name")
	value := []byte("alice")

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		store.Put(key, value)

		x, y := store.Get(key)
		_ = x
		_ = y
	}
}
func TestConcurrentHammer(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10000; j++ { // 100*10000 = 1M ops
				k := fmt.Sprintf("k-%d", rand.Intn(100))
				s.Put([]byte(k), []byte("v"))
				s.Get([]byte(k))
				s.Delete([]byte(k))
			}
		}()
	}
	wg.Wait()
}
