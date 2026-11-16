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

// An empty table accepts anything, so a value larger than maxSize still gets in.
func (m *MemTable) Fits(key, value []byte) bool {
	if m.length == 0 {
		return true
	}
	return m.length+m.growth(key, value) <= m.maxSize
}

func (m *MemTable) growth(key, value []byte) int {
	if old, ok := m.data[string(key)]; ok {
		return len(value) - len(old)
	}
	if _, ok := m.deleted[string(key)]; ok {
		return len(value)
	}
	return len(key) + len(value)
}

func (m *MemTable) Put(key, value []byte) {
	m.length += m.growth(key, value)
	m.data[string(key)] = value
	delete(m.deleted, string(key))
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

func (m *MemTable) Delete(key []byte) {
	k := string(key)
	if v, ok := m.data[k]; ok {
		delete(m.data, k)
		m.length -= len(v)
	} else if _, ok := m.deleted[k]; !ok {
		m.length += len(k)
	}
	m.deleted[k] = struct{}{}
}

func (m *MemTable) Length() int {
	return m.length
}

func (m *MemTable) Empty() bool {
	return len(m.data) == 0 && len(m.deleted) == 0
}

func (m *MemTable) Snapshot() Snapshot {
	return Snapshot{Data: m.data, Size: m.length, Deleted: m.deleted}
}

func (m *MemTable) Reset() {
	m.data = make(map[string][]byte)
	m.length = 0
	m.deleted = make(map[string]struct{})
}
