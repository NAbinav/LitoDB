package engine

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestCrashRecoveryStress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	seedKey := "__seed__"

	for round := 0; round < 30; round++ {
		s, err := New(path)
		if err != nil {
			t.Fatalf("round %d New: %v", round, err)
		}

		model := map[string]string{seedKey: "seed"}
		if round == 0 {
			s.Put([]byte(seedKey), []byte("seed"))
		}

		rng := rand.New(rand.NewSource(int64(round + 1)))
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("key-%d", rng.Intn(15))
			if rng.Intn(3) < 2 {
				v := fmt.Sprintf("v-%02d", rng.Intn(50))
				s.Put([]byte(k), []byte(v))
				model[k] = v
			} else {
				s.Delete([]byte(k))
				delete(model, k)
			}
		}

		if err := s.Close(); err != nil {
			t.Fatalf("round %d Close: %v", round, err)
		}

		s2, err := New(path)
		if err != nil {
			t.Fatalf("round %d reopen: %v", round, err)
		}

		for k, want := range model {
			if got, ok := s2.Get([]byte(k)); !ok || string(got) != want {
				t.Fatalf("round %d key %q mismatch: want %q got %q ok=%v", round, k, want, got, ok)
			}
		}
		for i := 0; i < 15; i++ {
			k := fmt.Sprintf("key-%d", i)
			if _, inModel := model[k]; !inModel {
				if _, ok := s2.Get([]byte(k)); ok {
					t.Fatalf("round %d unexpected key %q survived", round, k)
				}
			}
		}
		s2.Close()
	}
}

func TestTruncatedWalRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, _ := New(path)
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("b"), []byte("2"))
	s.Put([]byte("c"), []byte("3"))
	s.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-5], 0644); err != nil {
		t.Fatal(err)
	}

	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen on truncated wal: %v", err)
	}
	defer s2.Close()
	if v, ok := s2.Get([]byte("a")); !ok || string(v) != "1" {
		t.Fatalf("clean prefix not recovered")
	}
}

func TestCorruptWalChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, _ := New(path)
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("b"), []byte("2"))
	s.Put([]byte("c"), []byte("3"))
	s.Close()

	data, _ := os.ReadFile(path)
	data[23] ^= 0xFF
	os.WriteFile(path, data, 0644)

	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen on corrupt wal: %v", err)
	}
	defer s2.Close()
	if v, ok := s2.Get([]byte("a")); !ok || string(v) != "1" {
		t.Fatalf("record 1 not recovered")
	}
}
