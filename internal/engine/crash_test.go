package engine

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// TestCrashRecoveryStress runs random ops while tracking a final-state model,
// then reopens the store WITHOUT Close (simulated crash) and verifies the
// recovered state exactly matches the model. Because WAL.Append syncs per op,
// every acknowledged op is durable, so final state must match the model.
func TestCrashRecoveryStress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	seedKey := "__seed__"

	for round := 0; round < 30; round++ {
		s, err := New(path)
		if err != nil {
			t.Fatalf("round %d New: %v", round, err)
		}

		// model of final state, seeded from prior rounds' seed key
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

		// crash: do not Close(); reopen fresh store from same disk state
		s2, err := New(path)
		if err != nil {
			t.Fatalf("round %d reopen: %v", round, err)
		}

		// recovered state must match model exactly
		for k, want := range model {
			if got, ok := s2.Get([]byte(k)); !ok || string(got) != want {
				t.Fatalf("round %d key %q mismatch: want %q got %q ok=%v", round, k, want, got, ok)
			}
		}
		// no extra keys outside model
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

// TestTruncatedWalRecovery: a crashed tail (partial record) must be dropped,
// clean prefix must survive, no panic.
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

// TestCorruptWalChecksum: a record with a flipped checksum must be discarded,
// prior records must survive.
func TestCorruptWalChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, _ := New(path)
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("b"), []byte("2"))
	s.Put([]byte("c"), []byte("3"))
	s.Close()

	data, _ := os.ReadFile(path)
	// flip a byte in the header of the 2nd record -> breaks its crc.
	// record length: 17-header +1+1 (k,v) +4 (crc) = 23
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
