package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

var ErrCorrupt = errors.New("wal: corrupt or truncated record")

const (
	OpPut    byte = 1
	OpDelete byte = 2
)

type Reader struct{ r io.Reader }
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
	return rec, nil
}

// Recover replays the WAL from the start, applying each record via fn.
// Stops cleanly (ignores) a truncated/corrupt tail, matching recovery rules.
func (w *WAL) Recover(fn func(Record) error) error {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := &Reader{r: w.file}
	for {
		rec, err := r.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return nil // truncated/corrupt tail: stop, keep what we have
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}
func (w *WAL) Reader() *Reader { return &Reader{r: w.file} }
