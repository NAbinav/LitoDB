package store

import (
	"fmt"

	"github.com/NAbinav/LitoDB/internal/engine"
)

type DB struct {
	e *engine.Store
}

func Open(path string) (*DB, error) {
	e, err := engine.New(path)
	if err != nil {
		return nil, fmt.Errorf("litodb: open: %w", err)
	}
	return &DB{e: e}, nil
}

func (d *DB) Put(key, value []byte) error {
	return d.e.Put(key, value)
}

func (d *DB) Get(key []byte) ([]byte, error) {
	return d.e.Get(key)
}

func (d *DB) Delete(key []byte) error {
	return d.e.Delete(key)
}

func (d *DB) Exists(key []byte) (bool, error) {
	return d.e.Exists(key)
}

func (d *DB) Close() error {
	return d.e.Close()
}
