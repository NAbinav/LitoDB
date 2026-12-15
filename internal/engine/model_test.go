package engine

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func flushAll(s *Store) error {
	for _, sh := range s.shards {
		if err := sh.flush(); err != nil {
			return err
		}
	}
	return nil
}

func TestModelAcrossFlushAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	const memSize = 4 << 10

	s, err := newStore(path, memSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { s.Close() }()

	model := map[string]string{}
	rng := rand.New(rand.NewSource(1))
	const keys = 64

	verify := func(step int) {
		t.Helper()
		for i := 0; i < keys; i++ {
			k := fmt.Sprintf("key-%02d", i)
			want, inModel := model[k]
			got, err := s.Get([]byte(k))
			ok := err == nil
			if ok != inModel || string(got) != want {
				t.Fatalf("step %d key %s: got %q ok=%v, want %q ok=%v", step, k, got, ok, want, inModel)
			}
			if e, err := s.Exists([]byte(k)); err != nil || e != inModel {
				t.Fatalf("step %d key %s: Exists = %v, want %v", step, k, !inModel, inModel)
			}
		}
	}
	reopen := func() {
		t.Helper()
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if s, err = newStore(path, memSize); err != nil {
			t.Fatalf("reopen: %v", err)
		}
	}

	for i := 0; i < 10000; i++ {
		k := fmt.Sprintf("key-%02d", rng.Intn(keys))
		switch r := rng.Intn(100); {
		case r < 55:
			n := rng.Intn(300)
			if rng.Intn(200) == 0 {
				n = 2 * memSize
			}
			v := strings.Repeat("x", n) + fmt.Sprint(i)
			if err := s.Put([]byte(k), []byte(v)); err != nil {
				t.Fatalf("step %d Put: %v", i, err)
			}
			model[k] = v
		case r < 75:
			if err := s.Delete([]byte(k)); err != nil {
				t.Fatalf("step %d Delete: %v", i, err)
			}
			delete(model, k)
		case r < 99:
			want, inModel := model[k]
			got, err := s.Get([]byte(k))
			ok := err == nil
			if ok != inModel || string(got) != want {
				t.Fatalf("step %d Get %s: got %q ok=%v, want %q ok=%v", i, k, got, ok, want, inModel)
			}
		default:
			reopen()
			verify(i)
		}
	}
	verify(-1)
	totalSSTables := 0
	for _, sh := range s.shards {
		totalSSTables += len(sh.sstables)
	}
	if totalSSTables == 0 {
		t.Fatal("test never flushed; memtable too large for the workload")
	}
	reopen()
	verify(-2)
}

// Simulates a crash after the SSTable is written but before the WAL is reset.
func TestCrashBetweenFlushAndWALReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("a"), []byte("2"))
	s.Delete([]byte("z"))
	for _, sh := range s.shards {
		if err := sh.wal.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
	}
	stale := make(map[string][]byte, len(s.shards))
	for _, sh := range s.shards {
		b, err := os.ReadFile(sh.path)
		if err != nil {
			t.Fatal(err)
		}
		stale[sh.path] = b
	}
	if err := flushAll(s); err != nil {
		t.Fatalf("flush: %v", err)
	}
	for _, sh := range s.shards {
		if st, _ := os.Stat(sh.path); st.Size() != 0 {
			t.Fatalf("wal size after flush = %d, want 0", st.Size())
		}
	}
	s.Close()
	for p, b := range stale {
		if err := os.WriteFile(p, b, 0644); err != nil {
			t.Fatal(err)
		}
	}

	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for _, sh := range s2.shards {
		if !sh.memTable.Empty() {
			t.Fatal("stale WAL records were replayed into the memtable")
		}
	}
	if v, err := s2.Get([]byte("a")); err != nil || string(v) != "2" {
		t.Fatalf("a = %q, %v; want 2", v, err)
	}
	s2.Put([]byte("b"), []byte("3"))
	s2.Close()

	s3, err := New(path)
	if err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	defer s3.Close()
	if v, err := s3.Get([]byte("b")); err != nil || string(v) != "3" {
		t.Fatalf("b = %q, %v; want 3", v, err)
	}
}
