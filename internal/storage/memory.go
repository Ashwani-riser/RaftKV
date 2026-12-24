package storage

import (
	"errors"
	"sort"
)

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
		return "", errors.Join(ErrKeyNotFound, errors.New(key))
	}

	return value, nil
}

func (s *InMemoryStore) Delete(key string) error {
	if _, exists := s.data[key]; !exists {
		return ErrKeyNotFound
	}

	delete(s.data, key)
	return nil
}

func (s *InMemoryStore) Scan(
	startKey string,
	endKey string,
) ([]Entry, error) {
	if startKey != "" && endKey != "" && startKey >= endKey {
		return nil, nil
	}

	keys := make([]string, 0, len(s.data))

	for key := range s.data {
		if startKey != "" && key < startKey {
			continue
		}

		if endKey != "" && key >= endKey {
			continue
		}

		keys = append(keys, key)
	}

	sort.Strings(keys)

	entries := make([]Entry, 0, len(keys))

	for _, key := range keys {
		entries = append(entries, Entry{
			Key:   key,
			Value: s.data[key],
		})
	}

	return entries, nil
}

var _ Store = (*InMemoryStore)(nil)
