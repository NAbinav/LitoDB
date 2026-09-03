package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/NAbinav/LitoDB/internal/engine"
)

func main() {
	dir := flag.String("dir", os.TempDir(), "dir to hold wal file")
	writes := flag.Int("writes", 10000, "number of put/delete ops to measure")
	reads := flag.Int("reads", 100000, "number of get ops to measure")
	flag.Parse()

	path := filepath.Join(*dir, fmt.Sprintf("stress-%d.wal", os.Getpid()))
	store, err := engine.New(path)
	if err != nil {
		log.Fatalf("New: %v", err)
	}
	defer store.Close()
	defer os.Remove(path)

	key := []byte("k")
	val := []byte("value-1234567890")

	// writes
	n := *writes
	start := time.Now()
	for i := 0; i < n; i++ {
		store.Put(key, val)
	}
	d := time.Since(start)
	fmt.Printf("write: %d ops in %v = %.0f op/s (%.1f us/op)\n", n, d, float64(n)/d.Seconds(), d.Seconds()*1e6/float64(n))

	// reads
	n = *reads
	start = time.Now()
	for i := 0; i < n; i++ {
		store.Get(key)
	}
	d = time.Since(start)
	fmt.Printf("read:  %d ops in %v = %.0f op/s (%.1f us/op)\n", n, d, float64(n)/d.Seconds(), d.Seconds()*1e6/float64(n))
}
