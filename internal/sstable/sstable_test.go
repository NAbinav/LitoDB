package sstable

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSSTableDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.sst")

	var blob []byte
	blob = append(blob, Serialize([]byte("k1"), []byte("v1"), 0)...)
	blob = append(blob, Serialize([]byte("k2"), nil, 1)...)
	blob = append(blob, Serialize([]byte("k3"), []byte("v3"), 0)...)
	if err := os.WriteFile(path, blob, 0644); err != nil {
		t.Fatalf("write: %v", err)
	}

	tbl, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer tbl.Close()

	if v, ok, del, _ := tbl.Get([]byte("k1")); !ok || string(v) != "v1" || del {
		t.Fatalf("k1 = %q, %v; want %q, true", v, ok, "v1")
	}
	if v, ok, del, _ := tbl.Get([]byte("k2")); ok || !del {
		t.Fatalf("k2 = %q, ok=%v del=%v; want absent with del=true", v, ok, del)
	}
	if v, ok, del, _ := tbl.Get([]byte("k3")); !ok || string(v) != "v3" || del {
		t.Fatalf("k3 = %q, %v; want %q, true", v, ok, "v3")
	}
}
