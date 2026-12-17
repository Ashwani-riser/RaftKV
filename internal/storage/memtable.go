package storage

import (
	"math/rand"
	"sync"
)

const maxLevel = 16

type skipNode struct {
	key     string
	value   string
	forward []*skipNode
}

type MemTable struct {
	mu     sync.RWMutex
	head   *skipNode
	level  int
	length int
}

type Entry struct {
	Key   string
	Value string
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

func (m *MemTable) Put(key string, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	update := make([]*skipNode, maxLevel)
	current := m.head

	// Find the correct position from highest level to lowest.
	for i := m.level - 1; i >= 0; i-- {
		for current.forward[i] != nil &&
			current.forward[i].key < key {
			current = current.forward[i]
		}

		update[i] = current
	}

	current = current.forward[0]

	// Update value if key already exists.
	if current != nil && current.key == key {
		current.value = value
		return nil
	}

	newLevel := randomLevel()

	if newLevel > m.level {
		for i := m.level; i < newLevel; i++ {
			update[i] = m.head
		}
		m.level = newLevel
	}

	newNode := &skipNode{
		key:     key,
		value:   value,
		forward: make([]*skipNode, newLevel),
	}

	for i := 0; i < newLevel; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}

	m.length++

	return nil
}

func (m *MemTable) Get(key string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	current := m.head

	for i := m.level - 1; i >= 0; i-- {
		for current.forward[i] != nil &&
			current.forward[i].key < key {
			current = current.forward[i]
		}
	}

	current = current.forward[0]

	if current == nil || current.key != key {
		return "", ErrKeyNotFound
	}

	return current.value, nil
}

func (m *MemTable) Delete(key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	update := make([]*skipNode, maxLevel)
	current := m.head

	for i := m.level - 1; i >= 0; i-- {
		for current.forward[i] != nil &&
			current.forward[i].key < key {
			current = current.forward[i]
		}

		update[i] = current
	}

	current = current.forward[0]

	if current == nil || current.key != key {
		return ErrKeyNotFound
	}

	for i := 0; i < m.level; i++ {
		if update[i].forward[i] != current {
			break
		}

		update[i].forward[i] = current.forward[i]
	}

	m.length--

	for m.level > 1 && m.head.forward[m.level-1] == nil {
		m.level--
	}

	return nil
}

func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.length
}

// Entries returns all entries in sorted key order.
func (m *MemTable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]Entry, 0, m.length)

	current := m.head.forward[0]

	for current != nil {
		entries = append(entries, Entry{
			Key:   current.key,
			Value: current.value,
		})

		current = current.forward[0]
	}

	return entries
}
