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
			if got, err := s2.Get([]byte(k)); err != nil || string(got) != want {
				t.Fatalf("round %d key %q mismatch: want %q got %q err=%v", round, k, want, got, err)
			}
		}
		for i := 0; i < 15; i++ {
			k := fmt.Sprintf("key-%d", i)
			if _, inModel := model[k]; !inModel {
				if _, err := s2.Get([]byte(k)); err == nil {
					t.Fatalf("round %d unexpected key %q survived", round, k)
				}
			}
		}
		s2.Close()
	}
}

func sameShardKeys(s *Store, n int) [][]byte {
	var keys [][]byte
	var target *Shard
	for i := 0; len(keys) < n; i++ {
		k := []byte(fmt.Sprintf("k%d", i))
		sh := s.shardFor(k)
		if target == nil {
			target = sh
		}
		if sh == target {
			keys = append(keys, k)
		}
	}
	return keys
}

func TestTruncatedWalRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, _ := New(path)
	keys := sameShardKeys(s, 3)
	s.Put(keys[0], []byte("1"))
	s.Put(keys[1], []byte("2"))
	s.Put(keys[2], []byte("3"))
	walPath := s.shardFor(keys[0]).path
	s.Close()

	data, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walPath, data[:len(data)-5], 0644); err != nil {
		t.Fatal(err)
	}

	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen on truncated wal: %v", err)
	}
	defer s2.Close()
	if v, err := s2.Get(keys[0]); err != nil || string(v) != "1" {
		t.Fatalf("clean prefix not recovered")
	}
}

func TestCorruptWalChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, _ := New(path)
	keys := sameShardKeys(s, 3)
	s.Put(keys[0], []byte("1"))
	s.Put(keys[1], []byte("2"))
	s.Put(keys[2], []byte("3"))
	walPath := s.shardFor(keys[0]).path
	s.Close()

	data, _ := os.ReadFile(walPath)
	data[17+len(keys[0])+1] ^= 0xFF
	os.WriteFile(walPath, data, 0644)

	if _, err := New(path); err == nil {
		t.Fatal("mid-log corruption must return an error")
	}
}
