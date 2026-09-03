package engine

import (
	"sync"

	"github.com/NAbinav/LitoDB/internal/wal"
)

type Store struct {
	mu   sync.RWMutex
	data map[string][]byte
	seq  uint64
	wal  *wal.WAL
}

func New(path string) (*Store, error) {
	w, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	s := &Store{
		data: make(map[string][]byte),
		wal:  w,
	}
	if err := s.replay(); err != nil {
		w.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.wal.Close()
}

func (s *Store) Put(key, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	walLog := wal.Serialize(s.seq, key, value, wal.OpPut)
	_ = s.wal.Append(walLog)
	s.data[string(key)] = append([]byte(nil), value...)
}

func (s *Store) Get(key []byte) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, ok := s.data[string(key)]
	if !ok {
		return nil, false
	}

	return append([]byte(nil), value...), true
}

func (s *Store) Delete(key []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := s.data[string(key)]
	if !ok {
		return false
	}
	s.seq++
	walLog := wal.Serialize(s.seq, key, nil, wal.OpDelete)
	_ = s.wal.Append(walLog)

	delete(s.data, string(key))

	return ok
}
func (s *Store) Exists(key []byte) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.data[string(key)]
	return ok
}
func (s *Store) apply(key, value []byte, op byte) {
	if op == wal.OpDelete {
		delete(s.data, string(key))
	} else {
		s.data[string(key)] = append([]byte(nil), value...)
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
