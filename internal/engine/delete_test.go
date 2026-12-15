package engine

import (
	"path/filepath"
	"testing"
)

// Delete must survive flush: once deleted, Get stays absent even though an
// older SSTable still holds the value.
func TestDeleteAcrossFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()

	s.Put([]byte("k"), []byte("v"))
	if err := flushAll(s); err != nil {
		t.Fatal(err)
	}

	s.Delete([]byte("k"))

	if v, err := s.Get([]byte("k")); err == nil {
		t.Fatalf("Get after Delete = %q, true; want absent", v)
	}
}
