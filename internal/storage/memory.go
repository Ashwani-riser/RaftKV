package storage

import "fmt"

type InMemoryStore struct {
	data map[string]string
}

func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{
		data: make(map[string]string),
	}
}

func (s *InMemoryStore) Put(key string, value string) error {
	s.data[key] = value
	return nil
}

func (s *InMemoryStore) Get(key string) (string, error) {
	value, exists := s.data[key]

	if !exists {
		return "", fmt.Errorf("key not found: %s", key)
	}

	return value, nil
}

func (s *InMemoryStore) Delete(key string) error {
	if _, exists := s.data[key]; !exists {
		return fmt.Errorf("key not found: %s", key)
	}

	delete(s.data, key)
	return nil
}
