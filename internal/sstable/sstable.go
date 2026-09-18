package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"sort"

	"github.com/NAbinav/LitoDB/internal/memtable"
)

type SSTable struct {
	file    *os.File
	keys    [][]byte
	offsets []int64
}

func Write(path string, snap memtable.Snapshot) (*SSTable, error) {
	keys := make([]string, 0, len(snap.Data))
	for k := range snap.Data {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	t := &SSTable{file: f}
	var offset int64
	for _, k := range keys {
		blob := Serialize([]byte(k), snap.Data[k])
		n, err := f.Write(blob)
		if err != nil {
			f.Close()
			return nil, err
		}
		t.keys = append(t.keys, []byte(k))
		t.offsets = append(t.offsets, offset)
		offset += int64(n)
	}
	return t, nil
}

func Open(path string) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t := &SSTable{file: f}
	var offset int64
	for {
		rec, err := readRecord(f)
		if err == io.EOF {
			break
		}
		if err != nil {
			f.Close()
			return nil, err
		}
		t.keys = append(t.keys, rec[0])
		t.offsets = append(t.offsets, offset)
		offset += int64(len(rec[0]) + len(rec[1]) + 12)
	}
	return t, nil
}

func (t *SSTable) Get(key []byte) ([]byte, bool) {
	i := sort.Search(len(t.keys), func(i int) bool {
		return bytes.Compare(t.keys[i], key) >= 0
	})
	if i >= len(t.keys) || !bytes.Equal(t.keys[i], key) {
		return nil, false
	}
	start := t.offsets[i]
	var end int64
	if i+1 < len(t.offsets) {
		end = t.offsets[i+1]
	} else {
		st, err := t.file.Stat()
		if err != nil {
			return nil, false
		}
		end = st.Size()
	}
	buf := make([]byte, end-start)
	if _, err := t.file.ReadAt(buf, start); err != nil {
		return nil, false
	}
	keyLen := binary.BigEndian.Uint32(buf[0:4])
	valLen := binary.BigEndian.Uint32(buf[4:8])
	value := buf[8+keyLen : 8+keyLen+valLen]
	return append([]byte(nil), value...), true
}

func (t *SSTable) Close() error {
	return t.file.Close()
}

func Serialize(key, value []byte) []byte {
	record := make([]byte, 0, len(key)+len(value)+12)
	record = binary.BigEndian.AppendUint32(record, uint32(len(key)))
	record = binary.BigEndian.AppendUint32(record, uint32(len(value)))
	record = append(record, key...)
	record = append(record, value...)
	record = binary.BigEndian.AppendUint32(record, crc32.ChecksumIEEE(record))
	return record
}

func readRecord(r io.Reader) ([][]byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	keyLen := binary.BigEndian.Uint32(hdr[0:4])
	valLen := binary.BigEndian.Uint32(hdr[4:8])
	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, err
	}
	value := make([]byte, valLen)
	if _, err := io.ReadFull(r, value); err != nil {
		return nil, err
	}
	var crc [4]byte
	if _, err := io.ReadFull(r, crc[:]); err != nil {
		return nil, err
	}
	sum := crc32.ChecksumIEEE(hdr[:])
	sum = crc32.Update(sum, crc32.IEEETable, key)
	sum = crc32.Update(sum, crc32.IEEETable, value)
	if binary.BigEndian.Uint32(crc[:]) != sum {
		return nil, errors.New("sstable: corrupt record")
	}
	return [][]byte{key, value}, nil
}
