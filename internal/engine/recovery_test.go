package engine

import (
	"path/filepath"
	"testing"
)

func TestRecoveryAfterReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")

	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.Put([]byte("foo"), []byte("bar"))
	s.Put([]byte("baz"), []byte("qux"))
	s.Delete([]byte("foo")) // delete one to test tombstones
	s.Put([]byte("keep"), []byte("me"))
	s.Close()

	// simulate crash: reopen fresh store from same WAL
	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen New: %v", err)
	}
	defer s2.Close()

	if v, ok := s2.Get([]byte("foo")); ok {
		t.Fatalf("deleted key foo should be gone, got %q", v)
	}
	if v, ok := s2.Get([]byte("baz")); !ok || string(v) != "qux" {
		t.Fatalf("baz expected qux, got %q ok=%v", v, ok)
	}
	if v, ok := s2.Get([]byte("keep")); !ok || string(v) != "me" {
		t.Fatalf("keep expected me, got %q ok=%v", v, ok)
	}

	// seq should have continued from last record
	s2.Put([]byte("after"), []byte("reopen"))
	if v, ok := s2.Get([]byte("after")); !ok || string(v) != "reopen" {
		t.Fatalf("after-reopen put failed")
	}
}
