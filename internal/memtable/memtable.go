package memtable

type Snapshot struct {
	Data map[string][]byte
	Size int
}

type MemTable struct {
	data    map[string][]byte
	length  int
	maxSize int
}

func New(maxSize int) *MemTable {
	return &MemTable{
		data:    make(map[string][]byte),
		maxSize: maxSize,
	}
}

func (m *MemTable) Put(key, value []byte) {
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

func (m *MemTable) Delete(key []byte) bool {
	v, ok := m.data[string(key)]
	if !ok {
		return false
	}
	delete(m.data, string(key))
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
	snap := Snapshot{Data: m.data, Size: m.length}
	m.data = make(map[string][]byte)
	m.length = 0
	return snap
}
