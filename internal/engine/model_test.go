package engine

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
	if len(s.sstables) == 0 {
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
	if err := s.wal.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	stale, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if st, _ := os.Stat(path); st.Size() != 0 {
		t.Fatalf("wal size after flush = %d, want 0", st.Size())
	}
	s.Close()
	if err := os.WriteFile(path, stale, 0644); err != nil {
		t.Fatal(err)
	}

	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if !s2.memTable.Empty() {
		t.Fatal("stale WAL records were replayed into the memtable")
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
