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

	if v, err := s2.Get([]byte("foo")); err == nil {
		t.Fatalf("deleted key foo should be gone, got %q", v)
	}
	if v, err := s2.Get([]byte("baz")); err != nil || string(v) != "qux" {
		t.Fatalf("baz expected qux, got %q err=%v", v, err)
	}
	if v, err := s2.Get([]byte("keep")); err != nil || string(v) != "me" {
		t.Fatalf("keep expected me, got %q err=%v", v, err)
	}

	// seq should have continued from last record
	s2.Put([]byte("after"), []byte("reopen"))
	if v, err := s2.Get([]byte("after")); err != nil || string(v) != "reopen" {
		t.Fatalf("after-reopen put failed")
	}
}
