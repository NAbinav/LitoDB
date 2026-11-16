package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"github.com/NAbinav/LitoDB/internal/memtable"
)

type SSTable struct {
	file    *os.File
	size    int64
	keys    [][]byte
	offsets []int64
}

var ErrCorrupt = errors.New("sstable: corrupt record")

func Write(path string, snap memtable.Snapshot) (*SSTable, error) {
	keys := make([]string, 0, len(snap.Data))
	for k := range snap.Data {
		keys = append(keys, k)
	}
	for k := range snap.Deleted {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*SSTable, error) {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}

	t := &SSTable{file: f}
	bw := bufio.NewWriterSize(f, 64<<10)
	var offset int64
	for _, k := range keys {
		var blob []byte
		if _, del := snap.Deleted[k]; del {
			blob = Serialize([]byte(k), nil, byte(1))
		} else {
			blob = Serialize([]byte(k), snap.Data[k], byte(0))
		}
		n, err := bw.Write(blob)
		if err != nil {
			return fail(err)
		}
		t.keys = append(t.keys, []byte(k))
		t.offsets = append(t.offsets, offset)
		offset += int64(n)
	}
	t.size = offset
	if err := bw.Flush(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fail(err)
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, err
	}
	return t, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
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
		offset += int64(len(rec[0]) + len(rec[1]) + 13)
	}
	t.size = offset
	return t, nil
}

func (t *SSTable) Get(key []byte) (value []byte, found, deleted bool, err error) {
	i := sort.Search(len(t.keys), func(i int) bool {
		return bytes.Compare(t.keys[i], key) >= 0
	})
	if i >= len(t.keys) || !bytes.Equal(t.keys[i], key) {
		return nil, false, false, nil
	}
	start := t.offsets[i]
	end := t.size
	if i+1 < len(t.offsets) {
		end = t.offsets[i+1]
	}
	buf := make([]byte, end-start)
	if _, err := t.file.ReadAt(buf, start); err != nil {
		return nil, false, false, fmt.Errorf("sstable %s: read at %d: %w", t.file.Name(), start, err)
	}
	if len(buf) < 13 {
		return nil, false, false, ErrCorrupt
	}
	keyLen := binary.BigEndian.Uint32(buf[1:5])
	valLen := binary.BigEndian.Uint32(buf[5:9])
	body := 9 + int(keyLen) + int(valLen)
	if body+4 != len(buf) || crc32.ChecksumIEEE(buf[:body]) != binary.BigEndian.Uint32(buf[body:]) {
		return nil, false, false, ErrCorrupt
	}
	if buf[0] == byte(1) {
		return nil, false, true, nil
	}
	return buf[9+keyLen : body : body], true, false, nil
}

func (t *SSTable) Close() error {
	return t.file.Close()
}

func Serialize(key []byte, value []byte, op byte) []byte {
	record := make([]byte, 0, 8+len(key)+len(value)+4+1)
	record = append(record, op)
	record = binary.BigEndian.AppendUint32(record, uint32(len(key)))
	record = binary.BigEndian.AppendUint32(record, uint32(len(value)))
	record = append(record, key...)
	record = append(record, value...)
	record = binary.BigEndian.AppendUint32(record, crc32.ChecksumIEEE(record))
	return record
}

func readRecord(r io.Reader) ([][]byte, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	keyLen := binary.BigEndian.Uint32(hdr[1:5])
	valLen := binary.BigEndian.Uint32(hdr[5:9])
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
		return nil, ErrCorrupt
	}
	return [][]byte{key, value}, nil
}
