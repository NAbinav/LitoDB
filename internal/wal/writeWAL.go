package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
)

const maxBuffer = 64 * 1024

type WAL struct {
	mu   sync.Mutex
	file *os.File
	buf  []byte
}

func Open(filename string) (*WAL, error) {
	f, err := os.OpenFile(filename, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}
	return &WAL{file: f}, nil
}

func (w *WAL) AppendRecord(seq uint64, key, value []byte, op byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	needed := 8 + 1 + 4 + 4 + len(key) + len(value) + 4
	if cap(w.buf)-len(w.buf) < needed {
		newCap := len(w.buf) + needed
		if needed <= maxBuffer {
			if doubled := 2 * cap(w.buf); doubled > newCap {
				newCap = doubled
			}
		}
		grown := make([]byte, len(w.buf), newCap)
		copy(grown, w.buf)
		w.buf = grown
	}

	start := len(w.buf)
	w.buf = binary.BigEndian.AppendUint64(w.buf, seq)
	w.buf = append(w.buf, op)
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(key)))
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(value)))
	w.buf = append(w.buf, key...)
	w.buf = append(w.buf, value...)
	w.buf = binary.BigEndian.AppendUint32(w.buf, crc32.ChecksumIEEE(w.buf[start:]))

	if len(w.buf) >= maxBuffer {
		return w.flushLocked()
	}
	return nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

func (w *WAL) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeLocked()
}

func (w *WAL) writeLocked() error {
	if len(w.buf) == 0 {
		return nil
	}
	if _, err := w.file.Write(w.buf); err != nil {
		return fmt.Errorf("failed to write data to WAL: %w", err)
	}
	w.buf = w.buf[:0]
	return nil
}

func (w *WAL) flushLocked() error {
	if w.file == nil {
		return nil
	}
	if err := w.writeLocked(); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = w.buf[:0]
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}
	err := w.flushLocked()
	cerr := w.file.Close()
	w.file = nil
	if err != nil {
		return err
	}
	return cerr
}
