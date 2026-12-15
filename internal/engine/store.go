package engine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/NAbinav/LitoDB/internal/memtable"
	"github.com/NAbinav/LitoDB/internal/sstable"
	"github.com/NAbinav/LitoDB/internal/wal"
)

const (
	memTableSize = 4 << 20
	numShards    = 16
	syncInterval = 10 * time.Millisecond
)

const (
	MaxKeySize   = 64 << 10
	MaxValueSize = 32 << 20
)

var (
	ErrNotFound      = errors.New("engine: key not found")
	ErrClosed        = errors.New("engine: store closed")
	ErrEmptyKey      = errors.New("engine: empty key")
	ErrKeyTooLarge   = errors.New("engine: key too large")
	ErrValueTooLarge = errors.New("engine: value too large")
)

func checkKey(key []byte) error {
	switch {
	case len(key) == 0:
		return ErrEmptyKey
	case len(key) > MaxKeySize:
		return ErrKeyTooLarge
	}
	return nil
}

type Store struct {
	shards    []*Shard
	dir       string
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	started   bool
}

type Shard struct {
	mu       sync.RWMutex
	closed   bool
	memTable *memtable.MemTable
	sstables []*sstable.SSTable
	seq      uint64
	dir      string
	prefix   string
	wal      *wal.WAL
	path     string
}

func New(path string) (*Store, error) {
	return newStore(path, memTableSize)
}

func newStore(path string, memSize int) (*Store, error) {
	s := &Store{
		shards: make([]*Shard, numShards),
		dir:    filepath.Dir(path),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	for i := range s.shards {
		sh, err := newShard(shardPath(path, i), memSize)
		if err != nil {
			s.Close()
			return nil, err
		}
		s.shards[i] = sh
	}
	s.started = true
	go s.syncLoop()
	return s, nil
}

func (s *Store) syncLoop() {
	defer close(s.done)
	dirFd, err := os.Open(s.dir)
	if err == nil {
		defer dirFd.Close()
	}
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			for _, sh := range s.shards {
				_ = sh.wal.Flush()
			}
			synced := dirFd != nil && unix.Syncfs(int(dirFd.Fd())) == nil
			if !synced {
				for _, sh := range s.shards {
					_ = sh.wal.Sync()
				}
			}
		}
	}
}

func shardPath(path string, i int) string {
	base := filepath.Base(path)
	ext := filepath.Ext(base)
	prefix := strings.TrimSuffix(base, ext)
	return filepath.Join(filepath.Dir(path), fmt.Sprintf("%s-s%02d%s", prefix, i, ext))
}

func newShard(path string, memSize int) (*Shard, error) {
	w, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	base := filepath.Base(path)
	sh := &Shard{
		memTable: memtable.New(memSize),
		dir:      filepath.Dir(path),
		prefix:   strings.TrimSuffix(base, filepath.Ext(base)),
		wal:      w,
		path:     path,
	}
	flushedSeq, err := sh.loadSSTables()
	if err == nil {
		err = sh.replay(flushedSeq)
	}
	if err != nil {
		sh.Close()
		return nil, err
	}
	return sh, nil
}

func (s *Shard) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	errs := []error{s.wal.Close()}
	for _, t := range s.sstables {
		errs = append(errs, t.Close())
	}
	return errors.Join(errs...)
}

func (s *Shard) Put(key, value []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if len(value) > MaxValueSize {
		return ErrValueTooLarge
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if !s.memTable.Fits(key, value) {
		if err := s.flush(); err != nil {
			return err
		}
	}
	if err := s.wal.AppendRecord(s.seq+1, key, value, wal.OpPut); err != nil {
		return err
	}
	s.seq++
	s.memTable.Put(key, append([]byte(nil), value...))
	return nil
}

func (s *Shard) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	return s.lookup(key)
}

func (s *Shard) lookup(key []byte) ([]byte, error) {
	if v, ok := s.memTable.Get(key); ok {
		return bytes.Clone(v), nil
	}
	if s.memTable.Deleted(key) {
		return nil, ErrNotFound
	}
	for i := len(s.sstables) - 1; i >= 0; i-- {
		v, found, deleted, err := s.sstables[i].Get(key)
		switch {
		case err != nil:
			return nil, err
		case deleted:
			return nil, ErrNotFound
		case found:
			return v, nil
		}
	}
	return nil, ErrNotFound
}

func (s *Shard) Delete(key []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if !s.memTable.Fits(key, nil) {
		if err := s.flush(); err != nil {
			return err
		}
	}
	if err := s.wal.AppendRecord(s.seq+1, key, nil, wal.OpDelete); err != nil {
		return err
	}
	s.seq++
	s.memTable.Delete(key)
	return nil
}

func (s *Shard) Exists(key []byte) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false, ErrClosed
	}
	_, err := s.lookup(key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (s *Shard) flush() error {
	if s.memTable.Empty() {
		return nil
	}
	name := fmt.Sprintf("%s-%020d.sst", s.prefix, s.seq)
	t, err := sstable.Write(filepath.Join(s.dir, name), s.memTable.Snapshot())
	if err != nil {
		return err
	}
	s.sstables = append(s.sstables, t)
	s.memTable.Reset()
	return s.wal.Reset()
}

func (s *Shard) loadSSTables() (uint64, error) {
	paths, err := filepath.Glob(filepath.Join(s.dir, s.prefix+"-*.sst"))
	if err != nil {
		return 0, err
	}
	slices.Sort(paths)
	var maxSeq uint64
	for _, p := range paths {
		num := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(p), s.prefix+"-"), ".sst")
		seq, err := strconv.ParseUint(num, 10, 64)
		if err != nil {
			continue
		}
		t, err := sstable.Open(p)
		if err != nil {
			return 0, err
		}
		s.sstables = append(s.sstables, t)
		maxSeq = seq
	}
	return maxSeq, nil
}

func (s *Shard) apply(key, value []byte, op byte) {
	if op == wal.OpDelete {
		s.memTable.Delete(key)
	} else {
		s.memTable.Put(key, append([]byte(nil), value...))
	}
}

func (s *Shard) replay(flushedSeq uint64) error {
	s.seq = flushedSeq
	return s.wal.Recover(func(rec wal.Record) error {
		// records at or below flushedSeq are already in an SSTable
		if rec.Seq > flushedSeq {
			s.apply(rec.Key, rec.Value, rec.Op)
			s.seq = rec.Seq
		}
		return nil
	})
}

func (s *Store) Close() error {
	if s.started {
		s.closeOnce.Do(func() { close(s.stop) })
		<-s.done
	}
	var errs []error
	for _, sh := range s.shards {
		if sh != nil {
			errs = append(errs, sh.Close())
		}
	}
	return errors.Join(errs...)
}

func (s *Store) Put(key, value []byte) error {
	return s.shardFor(key).Put(key, value)
}

func (s *Store) Get(key []byte) ([]byte, error) {
	return s.shardFor(key).Get(key)
}

func (s *Store) Delete(key []byte) error {
	return s.shardFor(key).Delete(key)
}

func (s *Store) Exists(key []byte) (bool, error) {
	return s.shardFor(key).Exists(key)
}

func (s *Store) shardFor(key []byte) *Shard {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return s.shards[h%uint32(len(s.shards))]
}
