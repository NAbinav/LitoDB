package wal

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func serializeForTest(seq uint64, key, value []byte, op byte) []byte {
	record := make([]byte, 0, 16+len(key)+len(value)+4+1)
	record = binary.BigEndian.AppendUint64(record, seq)
	record = append(record, op)
	record = binary.BigEndian.AppendUint32(record, uint32(len(key)))
	record = binary.BigEndian.AppendUint32(record, uint32(len(value)))
	record = append(record, key...)
	record = append(record, value...)
	record = binary.BigEndian.AppendUint32(record, crc32.ChecksumIEEE(record))
	return record
}

func TestAppendRecordRoundTrip(t *testing.T) {
	key := []byte("hello")
	val := []byte("world")

	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AppendRecord(7, key, val, OpPut); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if seq := binary.BigEndian.Uint64(raw[0:8]); seq != 7 {
		t.Fatalf("seq got %d want 7", seq)
	}
	if raw[8] != OpPut {
		t.Fatalf("op got %d want %d", raw[8], OpPut)
	}
	if k := binary.BigEndian.Uint32(raw[9:13]); int(k) != len(key) {
		t.Fatalf("keyLen got %d want %d", k, len(key))
	}
	if v := binary.BigEndian.Uint32(raw[13:17]); int(v) != len(val) {
		t.Fatalf("valLen got %d want %d", v, len(val))
	}
	gotKey := raw[17 : 17+len(key)]
	gotVal := raw[17+len(key) : 17+len(key)+len(val)]
	if !bytes.Equal(gotKey, key) || !bytes.Equal(gotVal, val) {
		t.Fatalf("key/val mismatch")
	}
	stored := binary.BigEndian.Uint32(raw[len(raw)-4:])
	want := crc32.ChecksumIEEE(raw[:len(raw)-4])
	if stored != want {
		t.Fatalf("crc mismatch")
	}

	r := &Reader{r: bytes.NewReader(raw)}
	rec, err := r.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if rec.Seq != 7 || rec.Op != OpPut {
		t.Fatalf("parsed seq/op wrong: %d %d", rec.Seq, rec.Op)
	}
	if string(rec.Key) != string(key) || string(rec.Value) != string(val) {
		t.Fatalf("parsed key/val wrong")
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("expected EOF got %v", err)
	}
}

func TestReaderCorruptTail(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(serializeForTest(1, []byte("a"), []byte("1"), OpPut))
	buf.Write(serializeForTest(2, []byte("b"), []byte("2"), OpPut))
	full := serializeForTest(3, []byte("c"), []byte("3"), OpPut)
	trunc := full[:len(full)-6]
	buf.Write(trunc)

	r := &Reader{r: &buf}
	var got []Record
	for {
		rec, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if err == ErrCorrupt || err == io.ErrUnexpectedEOF {
				break
			}
			t.Fatalf("unexpected err: %v", err)
		}
		got = append(got, rec)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 clean records got %d", len(got))
	}
}
