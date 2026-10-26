package engine

import (
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/NAbinav/LitoDB/internal/memtable"
	"github.com/NAbinav/LitoDB/internal/sstable"
	"github.com/NAbinav/LitoDB/internal/wal"
)

const memTableSize = 4 << 20

type Store struct {
	mu       sync.RWMutex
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
	w, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	base := filepath.Base(path)
	s := &Store{
		memTable: memtable.New(memSize),
		dir:      filepath.Dir(path),
		prefix:   strings.TrimSuffix(base, filepath.Ext(base)),
		wal:      w,
		path:     path,
	}
	flushedSeq, err := s.loadSSTables()
	if err == nil {
		err = s.replay(flushedSeq)
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	for _, t := range s.sstables {
		t.Close()
	}
	return s.wal.Close()
}

func (s *Store) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.memTable.Fits(key, value) {
		if err := s.flush(); err != nil {
			return err
		}
	}
	if err := s.wal.Append(wal.Serialize(s.seq+1, key, value, wal.OpPut)); err != nil {
		return err
	}
	s.seq++
	s.memTable.Put(key, append([]byte(nil), value...))
	return nil
}

func (s *Store) Get(key []byte) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.memTable.Get(key); ok {
		return append([]byte(nil), v...), true
	}
	if s.memTable.Deleted(key) {
		return nil, false
	}
	for i := len(s.sstables) - 1; i >= 0; i-- {
		v, ok, deleted := s.sstables[i].Get(key)
		if deleted {
			return nil, false
		}
		if ok {
			return v, true
		}
	}
	return nil, false
}

func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.wal.Append(wal.Serialize(s.seq+1, key, nil, wal.OpDelete)); err != nil {
		return err
	}
	s.seq++
	s.memTable.Delete(string(key))
	return nil
}

func (s *Store) Exists(key []byte) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.memTable.Get(key); ok {
		return true
	}
	if s.memTable.Deleted(key) {
		return false
	}
	for i := len(s.sstables) - 1; i >= 0; i-- {
		_, ok, deleted := s.sstables[i].Get(key)
		if deleted {
			return false
		}
		if ok {
			return true
		}
	}
	return false
}

func (s *Store) flush() error {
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

func (s *Store) loadSSTables() (uint64, error) {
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

func (s *Store) apply(key, value []byte, op byte) {
	if op == wal.OpDelete {
		s.memTable.Delete(string(key))
	} else {
		s.memTable.Put(key, append([]byte(nil), value...))
	}
}

func (s *Store) replay(flushedSeq uint64) error {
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
