package engine

import (
	"fmt"
	"path/filepath"
	"sync"

	"github.com/NAbinav/LitoDB/internal/memtable"
	"github.com/NAbinav/LitoDB/internal/sstable"
	"github.com/NAbinav/LitoDB/internal/wal"
)

type Store struct {
	mu       sync.RWMutex
	memTable *memtable.MemTable
	sstables []*sstable.SSTable
	seq      uint64
	dir      string
	wal      *wal.WAL
	path     string
}

func New(path string) (*Store, error) {
	w, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	s := &Store{
		memTable: memtable.New(4 << 20),
		dir:      filepath.Dir(path),
		wal:      w,
		path:     path,
	}
	if err := s.replay(); err != nil {
		w.Close()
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

func (s *Store) Put(key, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.memTable.Full() {
		s.flush()
	}
	s.seq++
	walLog := wal.Serialize(s.seq, key, value, wal.OpPut)
	_ = s.wal.Append(walLog)
	s.memTable.Put(key, append([]byte(nil), value...))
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

func (s *Store) Delete(key []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.memTable.Delete(string(key))
	s.seq++
	walLog := wal.Serialize(s.seq, key, nil, wal.OpDelete)
	_ = s.wal.Append(walLog)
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

func (s *Store) flush() {
	snap := s.memTable.Flush()
	t, err := sstable.Write(filepath.Join(s.dir, fmt.Sprintf("sstable-%d.sst", s.seq)), snap)
	if err != nil {
		s.memTable = memtable.New(4 << 20)
		return
	}
	s.sstables = append(s.sstables, t)
}

func (s *Store) apply(key, value []byte, op byte) {
	if op == wal.OpDelete {
		s.memTable.Delete(string(key))
	} else {
		s.memTable.Put(key, append([]byte(nil), value...))
	}
}

func (s *Store) replay() error {
	var lastSeq uint64
	err := s.wal.Recover(func(rec wal.Record) error {
		if rec.Seq > lastSeq {
			lastSeq = rec.Seq
		}
		s.apply(rec.Key, rec.Value, rec.Op)
		return nil
	})
	s.seq = lastSeq
	return err
}
