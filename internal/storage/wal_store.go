package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/Ashwani-riser/raftkv/internal/wal"
)

type PersistentStore struct {
	mu     sync.Mutex
	memory *MemTable
	log    *wal.WAL
}

func OpenPersistentStore(path string) (*PersistentStore, error) {
	log, err := wal.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open persistent store: %w", err)
	}

	memory := NewMemTable()

	// Load existing SSTables first.
	sstableDir := filepath.Join(filepath.Dir(path), "sstables")

	if err := loadSSTables(sstableDir, memory); err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("load SSTables: %w", err)
	}

	// Replay WAL after SSTables so newer operations take precedence.
	records, err := log.Replay()
	if err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("replay WAL: %w", err)
	}

	for _, record := range records {
		switch record.Operation {
		case wal.OpPut:
			if err := memory.Put(record.Key, record.Value); err != nil {
				_ = log.Close()
				return nil, fmt.Errorf("replay PUT: %w", err)
			}

		case wal.OpDelete:
			if err := memory.Delete(record.Key); err != nil {
				_ = log.Close()
				return nil, fmt.Errorf("replay DELETE: %w", err)
			}
		}
	}

	return &PersistentStore{
		memory: memory,
		log:    log,
	}, nil
}

// loadSSTables loads existing SSTables in filename order.
func loadSSTables(dir string, memory *MemTable) error {
	files, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read SSTable directory: %w", err)
	}

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".sst") {
			continue
		}

		path := filepath.Join(dir, file.Name())

		table := &SSTable{
			path: path,
		}

		entries, err := table.ReadAll()
		if err != nil {
			return fmt.Errorf("read SSTable %s: %w", file.Name(), err)
		}

		for _, entry := range entries {
			if err := memory.Put(entry.Key, entry.Value); err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *PersistentStore) Put(key string, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	record := wal.Record{
		Operation: wal.OpPut,
		Key:       key,
		Value:     value,
	}

	if err := s.log.Append(record); err != nil {
		return fmt.Errorf("persist PUT: %w", err)
	}

	return s.memory.Put(key, value)
}

func (s *PersistentStore) Get(key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.memory.Get(key)
}

func (s *PersistentStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := s.memory.Get(key); err != nil {
		return err
	}

	record := wal.Record{
		Operation: wal.OpDelete,
		Key:       key,
	}

	if err := s.log.Append(record); err != nil {
		return fmt.Errorf("persist DELETE: %w", err)
	}

	return s.memory.Delete(key)
}

func (s *PersistentStore) FlushToSSTable(
	dir string,
	id uint64,
) (*SSTable, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entries := s.memory.Entries()

	if len(entries) == 0 {
		return nil, fmt.Errorf("cannot flush empty memtable")
	}

	table, err := WriteSSTable(dir, id, entries)
	if err != nil {
		return nil, fmt.Errorf("flush memtable to SSTable: %w", err)
	}

	return table, nil
}

func (s *PersistentStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.log.Close()
}

var _ Store = (*PersistentStore)(nil)
