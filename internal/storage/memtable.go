package storage

import (
	"math/rand"
	"sync"
)

const maxLevel = 16

type skipNode struct {
	key     string
	value   string
	deleted bool
	forward []*skipNode
}

type MemTable struct {
	mu     sync.RWMutex
	head   *skipNode
	level  int
	length int
}

type Entry struct {
	Key     string
	Value   string
	Deleted bool `json:"deleted,omitempty"`
}

func NewMemTable() *MemTable {
	return &MemTable{
		head: &skipNode{
			forward: make([]*skipNode, maxLevel),
		},
		level:  1,
		length: 0,
	}
}

// Randomly chooses the height of a new node.
func randomLevel() int {
	level := 1

	for level < maxLevel && rand.Intn(2) == 1 {
		level++
	}

	return level
}

// Finds the node for a key and returns its predecessor at each level.
func (m *MemTable) findNode(key string) (*skipNode, []*skipNode) {
	update := make([]*skipNode, maxLevel)
	current := m.head

	for i := m.level - 1; i >= 0; i-- {
		for current.forward[i] != nil &&
			current.forward[i].key < key {
			current = current.forward[i]
		}

		update[i] = current
	}

	return current.forward[0], update
}

// Inserts or updates an entry. Caller must hold the write lock.
func (m *MemTable) setEntry(entry Entry) {
	current, update := m.findNode(entry.Key)

	if current != nil && current.key == entry.Key {
		current.value = entry.Value
		current.deleted = entry.Deleted
		return
	}

	newLevel := randomLevel()

	if newLevel > m.level {
		for i := m.level; i < newLevel; i++ {
			update[i] = m.head
		}
		m.level = newLevel
	}

	newNode := &skipNode{
		key:     entry.Key,
		value:   entry.Value,
		deleted: entry.Deleted,
		forward: make([]*skipNode, newLevel),
	}

	for i := 0; i < newLevel; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}

	m.length++
}

func (m *MemTable) Put(key string, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.setEntry(Entry{
		Key:   key,
		Value: value,
	})

	return nil
}

// ApplyEntry restores either a normal entry or a tombstone.
func (m *MemTable) ApplyEntry(entry Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.setEntry(entry)
	return nil
}

// LookupEntry distinguishes an absent key from a tombstone.
func (m *MemTable) LookupEntry(key string) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	current, _ := m.findNode(key)

	if current == nil || current.key != key {
		return Entry{}, false
	}

	return Entry{
		Key:     current.key,
		Value:   current.value,
		Deleted: current.deleted,
	}, true
}

func (m *MemTable) Get(key string) (string, error) {
	entry, found := m.LookupEntry(key)

	if !found || entry.Deleted {
		return "", ErrKeyNotFound
	}

	return entry.Value, nil
}

func (m *MemTable) Delete(key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	current, _ := m.findNode(key)

	if current == nil || current.key != key || current.deleted {
		return ErrKeyNotFound
	}

	// Keep the node but mark it as deleted.
	current.value = ""
	current.deleted = true

	return nil
}

func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.length
}

// Entries returns all entries, including tombstones, in sorted key order.
func (m *MemTable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]Entry, 0, m.length)

	current := m.head.forward[0]

	for current != nil {
		entries = append(entries, Entry{
			Key:     current.key,
			Value:   current.value,
			Deleted: current.deleted,
		})

		current = current.forward[0]
	}

	return entries
}

// Scan returns live entries in the range [startKey, endKey).
// An empty startKey means no lower bound.
// An empty endKey means no upper bound.
func (m *MemTable) Scan(startKey string, endKey string) ([]Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if startKey != "" && endKey != "" && startKey >= endKey {
		return nil, nil
	}

	var current *skipNode

	if startKey == "" {
		current = m.head.forward[0]
	} else {
		current, _ = m.findNode(startKey)

		if current != nil && current.key < startKey {
			current = current.forward[0]
		}
	}

	entries := make([]Entry, 0)

	for current != nil {
		if endKey != "" && current.key >= endKey {
			break
		}

		if !current.deleted {
			entries = append(entries, Entry{
				Key:   current.key,
				Value: current.value,
			})
		}

		current = current.forward[0]
	}

	return entries, nil
}
