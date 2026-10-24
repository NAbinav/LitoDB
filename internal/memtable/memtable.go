package memtable

type Snapshot struct {
	Data    map[string][]byte
	Size    int
	Deleted map[string]struct{}
}

type MemTable struct {
	data    map[string][]byte
	deleted map[string]struct{}
	length  int
	maxSize int
}

func New(maxSize int) *MemTable {
	return &MemTable{
		data:    make(map[string][]byte),
		maxSize: maxSize,
		deleted: map[string]struct{}{},
	}
}

func (m *MemTable) Put(key, value []byte) {
	delete(m.deleted, string(key))
	oldval, exists := m.data[string(key)]
	if !exists {
		if m.length+len(key)+len(value) > m.maxSize {
			return
		}
		m.length += len(key) + len(value)
	} else {
		if m.length+len(value)-len(oldval) > m.maxSize {
			return
		}
		m.length += len(value) - len(oldval)
	}
	m.data[string(key)] = value
}

func (m *MemTable) Get(key []byte) ([]byte, bool) {
	v, ok := m.data[string(key)]
	return v, ok
}

// Deleted reports whether key carries a tombstone in this generation.
func (m *MemTable) Deleted(key []byte) bool {
	_, ok := m.deleted[string(key)]
	return ok
}

func (m *MemTable) Delete(key string) bool {
	m.deleted[key] = struct{}{}
	v, ok := m.data[key]
	if !ok {
		return false
	}
	delete(m.data, key)
	m.length -= len(key) + len(v)
	return true
}

func (m *MemTable) Length() int {
	return m.length
}

func (m *MemTable) Full() bool {
	return m.length >= m.maxSize
}

func (m *MemTable) Flush() Snapshot {
	snap := Snapshot{Data: m.data, Size: m.length, Deleted: m.deleted}
	m.data = make(map[string][]byte)
	m.length = 0
	m.deleted = make(map[string]struct{})
	return snap
}
