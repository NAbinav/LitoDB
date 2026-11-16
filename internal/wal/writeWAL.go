package wal

import (
	"fmt"
	"os"
	"sync"
	"time"
)

const (
	syncInterval = 10 * time.Millisecond
	maxBuffer    = 64 * 1024
)

type WAL struct {
	mu   sync.Mutex
	file *os.File
	buf  []byte
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func Open(filename string) (*WAL, error) {
	f, err := os.OpenFile(filename, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}
	w := &WAL{
		file: f,
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go w.syncLoop()
	return w, nil
}

func (w *WAL) syncLoop() {
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_ = w.Sync()
		case <-w.stop:
			_ = w.Sync()
			close(w.done)
			return
		}
	}
}

func (w *WAL) Append(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, data...)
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

func (w *WAL) flushLocked() error {
	if len(w.buf) == 0 {
		return nil
	}
	if _, err := w.file.Write(w.buf); err != nil {
		return fmt.Errorf("failed to write data to WAL: %w", err)
	}
	w.buf = w.buf[:0]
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
	w.once.Do(func() { close(w.stop) })
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}
