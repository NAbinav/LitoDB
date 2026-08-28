package wal

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestSerializeBasic(t *testing.T) {
	key := []byte("hello")
	val := []byte("world")
	rec := Serialize(1, key, val)

	seq := binary.BigEndian.Uint64(rec[0:8])
	if seq != 1 {
		t.Fatalf("seq got %d want 1", seq)
	}
	kLen := binary.BigEndian.Uint32(rec[8:12])
	vLen := binary.BigEndian.Uint32(rec[12:16])
	if int(kLen) != len(key) || int(vLen) != len(val) {
		t.Fatalf("len mismatch")
	}
	gotKey := rec[16 : 16+kLen]
	gotVal := rec[16+kLen : 16+kLen+vLen]
	if string(gotKey) != string(key) || string(gotVal) != string(val) {
		t.Fatalf("key/val mismatch")
	}
	crc := binary.BigEndian.Uint32(rec[len(rec)-4:])
	if crc != crc32.ChecksumIEEE(rec[:len(rec)-4]) {
		t.Fatalf("crc mismatch")
	}
}

func TestSerializeCorruption(t *testing.T) {
	rec := Serialize(5, []byte("foo"), []byte("bar"))
	rec[16] ^= 1 // corrupt key
	crc := binary.BigEndian.Uint32(rec[len(rec)-4:])
	if crc == crc32.ChecksumIEEE(rec[:len(rec)-4]) {
		t.Fatalf("crc should fail on corruption")
	}
}

func BenchmarkSerialize(b *testing.B) {
	key := []byte("test-key")
	val := []byte("test-value-123")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Serialize(uint64(i), key, val)
	}
}
