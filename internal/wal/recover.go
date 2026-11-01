package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

var ErrCorrupt = errors.New("wal: corrupt or truncated record")

const (
	OpPut    byte = 1
	OpDelete byte = 2
)

type Reader struct {
	r      io.Reader
	size   int64
	offset int64
	end    int64
}
type Record struct {
	Seq   uint64
	Key   []byte
	Value []byte
	Op    byte
}

func (r *Reader) Next() (Record, error) {
	var hdr [17]byte
	if _, err := io.ReadFull(r.r, hdr[:]); err != nil {
		return Record{}, err
	}
	seq := binary.BigEndian.Uint64(hdr[0:8])
	op := hdr[8]
	keyLen := binary.BigEndian.Uint32(hdr[9:13])
	valLen := binary.BigEndian.Uint32(hdr[13:17])
	r.end = r.offset + 17 + int64(keyLen) + int64(valLen) + 4
	if r.size > 0 && r.end > r.size {
		return Record{}, io.ErrUnexpectedEOF
	}
	rec := Record{Seq: seq, Op: op}
	rec.Key = make([]byte, keyLen)
	if _, err := io.ReadFull(r.r, rec.Key); err != nil {
		return Record{}, err
	}
	rec.Value = make([]byte, valLen)
	if _, err := io.ReadFull(r.r, rec.Value); err != nil {
		return Record{}, err
	}
	var crc [4]byte
	if _, err := io.ReadFull(r.r, crc[:]); err != nil {
		return Record{}, err
	}
	sum := crc32.ChecksumIEEE(hdr[:])
	sum = crc32.Update(sum, crc32.IEEETable, rec.Key)
	sum = crc32.Update(sum, crc32.IEEETable, rec.Value)
	if binary.BigEndian.Uint32(crc[:]) != sum {
		return Record{}, ErrCorrupt
	}
	r.offset = r.end
	return rec, nil
}

func (w *WAL) Recover(fn func(Record) error) error {
	st, err := w.file.Stat()
	if err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := &Reader{r: w.file, size: st.Size()}
	for {
		rec, err := r.Next()
		switch {
		case err == io.EOF:
			return nil
		case err == io.ErrUnexpectedEOF, err == ErrCorrupt && r.end == r.size:
			if err := w.file.Truncate(r.offset); err != nil {
				return err
			}
			return w.file.Sync()
		case err != nil:
			return fmt.Errorf("%w at offset %d", err, r.offset)
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}
func (w *WAL) Reader() *Reader { return &Reader{r: w.file} }
