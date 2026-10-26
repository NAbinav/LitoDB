package memtable

import "testing"

func TestFits(t *testing.T) {
	m := New(10)
	if !m.Fits([]byte("k"), make([]byte, 100)) {
		t.Fatal("empty table must accept an oversized entry")
	}
	m.Put([]byte("k"), []byte("12345"))
	if m.Fits([]byte("j"), []byte("12345")) {
		t.Fatal("6+6 > 10 should not fit")
	}
	if !m.Fits([]byte("k"), []byte("123456789")) {
		t.Fatal("overwrite is charged only the size difference")
	}
	if m.Fits([]byte("k"), []byte("1234567890")) {
		t.Fatal("overwrite growing to 11 should not fit")
	}
}
