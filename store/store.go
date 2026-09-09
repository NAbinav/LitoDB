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
	d.e.Put(key, value)
	return nil
}

func (d *DB) Get(key []byte) ([]byte, error) {
	v, ok := d.e.Get(key)
	if !ok {
		return nil, fmt.Errorf("litodb: key not found")
	}
	return v, nil
}

func (d *DB) Delete(key []byte) error {
	d.e.Delete(key)
	return nil
}

func (d *DB) Exists(key []byte) bool {
	return d.e.Exists(key)
}

func (d *DB) Close() error {
	return d.e.Close()
}
