package storage

import (
	"container/heap"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Ashwani-riser/raftkv/internal/wal"
)

type PersistentStore struct {
	mu       sync.Mutex
	memory   *MemTable
	log      *wal.WAL
	sstables []*SSTable
}

// compactionItem represents one current entry from an SSTable.
type compactionItem struct {
	entry   Entry
	tableID int
}

// compactionHeap is a min-heap ordered by key.
// For duplicate keys, newer SSTables get priority.
type compactionHeap []compactionItem

func (h compactionHeap) Len() int {
	return len(h)
}

func (h compactionHeap) Less(i, j int) bool {
	if h[i].entry.Key == h[j].entry.Key {
		return h[i].tableID < h[j].tableID
	}

	return h[i].entry.Key < h[j].entry.Key
}

func (h compactionHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *compactionHeap) Push(value any) {
	item := value.(compactionItem)
	*h = append(*h, item)
}

func (h *compactionHeap) Pop() any {
	old := *h
	n := len(old)

	item := old[n-1]
	*h = old[:n-1]

	return item
}

// newCompactionHeap initializes a min-heap.
func newCompactionHeap(items []compactionItem) *compactionHeap {
	h := compactionHeap(items)
	heap.Init(&h)

	return &h
}

func OpenPersistentStore(path string) (*PersistentStore, error) {
	return OpenPersistentStoreWithSync(path, true)
}

// OpenPersistentStoreWithSync opens a PersistentStore with configurable
// WAL fsync behavior. Disable sync only for benchmarks or controlled tests.
func OpenPersistentStoreWithSync(path string, syncOnAppend bool) (*PersistentStore, error) {
	log, err := wal.OpenWithSync(path, syncOnAppend)
	if err != nil {
		return nil, fmt.Errorf("open persistent store: %w", err)
	}

	memory := NewMemTable()

	// Load SSTable handles, newest first.
	sstableDir := filepath.Join(filepath.Dir(path), "sstables")

	sstables, err := loadSSTables(sstableDir)
	if err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("load SSTables: %w", err)
	}

	// Replay WAL after loading SSTable handles.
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
			if err := memory.ApplyEntry(Entry{
				Key:     record.Key,
				Deleted: true,
			}); err != nil {
				_ = log.Close()
				return nil, fmt.Errorf("replay DELETE: %w", err)
			}
		}
	}

	return &PersistentStore{
		memory:   memory,
		log:      log,
		sstables: sstables,
	}, nil
}

// loadSSTables loads SSTable handles in newest-first order.
// It does not load all SSTable entries into MemTable.
func loadSSTables(dir string) ([]*SSTable, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("read SSTable directory: %w", err)
	}

	var sstables []*SSTable

	for i := len(files) - 1; i >= 0; i-- {
		file := files[i]

		if file.IsDir() || !strings.HasSuffix(file.Name(), ".sst") {
			continue
		}

		path := filepath.Join(dir, file.Name())

		sstables = append(sstables, &SSTable{
			path: path,
		})
	}

	return sstables, nil
}

// getLocked searches MemTable first, then SSTables newest first.
// Caller must hold the store mutex.
func (s *PersistentStore) getLocked(key string) (string, error) {
	entry, found := s.memory.LookupEntry(key)

	if found {
		if entry.Deleted {
			return "", ErrKeyNotFound
		}

		return entry.Value, nil
	}

	for _, table := range s.sstables {
		entry, found, err := table.Lookup(key)
		if err != nil {
			return "", fmt.Errorf("lookup SSTable: %w", err)
		}

		if !found {
			continue
		}

		if entry.Deleted {
			return "", ErrKeyNotFound
		}

		return entry.Value, nil
	}

	return "", ErrKeyNotFound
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

	return s.getLocked(key)
}

func (s *PersistentStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := s.getLocked(key); err != nil {
		return err
	}

	record := wal.Record{
		Operation: wal.OpDelete,
		Key:       key,
	}

	if err := s.log.Append(record); err != nil {
		return fmt.Errorf("persist DELETE: %w", err)
	}

	return s.memory.ApplyEntry(Entry{
		Key:     key,
		Deleted: true,
	})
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

	s.sstables = append([]*SSTable{table}, s.sstables...)

	return table, nil
}

// CompactSSTables merges all active SSTables into one new SSTable.
//
// SSTables must be stored in newest-first order.
// The new SSTable ID must be greater than all existing SSTable IDs.
func (s *PersistentStore) CompactSSTables(
	dir string,
	id uint64,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.sstables) < 2 {
		return fmt.Errorf("compaction requires at least two SSTables")
	}

	// Validate that the output directory is the same as
	// the directory containing the existing SSTables.
	outputDir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("resolve compaction directory: %w", err)
	}

	var maxID uint64

	for _, table := range s.sstables {
		tableDir, err := filepath.Abs(filepath.Dir(table.path))
		if err != nil {
			return fmt.Errorf("resolve SSTable directory: %w", err)
		}

		if tableDir != outputDir {
			return fmt.Errorf("all SSTables must be in the compaction directory")
		}

		name := strings.TrimSuffix(filepath.Base(table.path), ".sst")

		tableID, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid SSTable filename %q: %w", name, err)
		}

		if tableID > maxID {
			maxID = tableID
		}
	}

	if id <= maxID {
		return fmt.Errorf(
			"compaction SSTable ID must be greater than existing maximum ID %d",
			maxID,
		)
	}

	// Open a sequential reader for every SSTable.
	readers := make([]*SSTableReader, len(s.sstables))

	defer func() {
		for _, reader := range readers {
			if reader != nil {
				_ = reader.Close()
			}
		}
	}()

	// Initialize heap with the first entry from every SSTable.
	var initialItems []compactionItem

	for tableID, table := range s.sstables {
		reader, err := table.OpenReader()
		if err != nil {
			return fmt.Errorf("open SSTable reader %d: %w", tableID, err)
		}

		readers[tableID] = reader

		entry, ok, err := reader.Next()
		if err != nil {
			return fmt.Errorf("read first entry from SSTable %d: %w", tableID, err)
		}

		if ok {
			initialItems = append(initialItems, compactionItem{
				entry:   entry,
				tableID: tableID,
			})
		}
	}

	h := newCompactionHeap(initialItems)

	// The merged output is kept sorted by key.
	// Tombstones are preserved.
	var mergedEntries []Entry

	for h.Len() > 0 {
		first := heap.Pop(h).(compactionItem)

		currentKey := first.entry.Key
		winner := first

		poppedItems := []compactionItem{first}

		for h.Len() > 0 && (*h)[0].entry.Key == currentKey {
			item := heap.Pop(h).(compactionItem)
			poppedItems = append(poppedItems, item)
		}

		// Advance each reader whose entry was consumed.
		for _, item := range poppedItems {
			nextEntry, ok, err := readers[item.tableID].Next()
			if err != nil {
				return fmt.Errorf(
					"read next entry from SSTable %d: %w",
					item.tableID,
					err,
				)
			}

			if ok {
				heap.Push(h, compactionItem{
					entry:   nextEntry,
					tableID: item.tableID,
				})
			}
		}

		// Keep the newest version, including tombstones.
		mergedEntries = append(mergedEntries, winner.entry)
	}

	if len(mergedEntries) == 0 {
		return fmt.Errorf("compaction produced no entries")
	}

	// Write and durably publish the new SSTable before
	// removing any old SSTable.
	newTable, err := WriteSSTable(dir, id, mergedEntries)
	if err != nil {
		return fmt.Errorf("write compacted SSTable: %w", err)
	}

	oldTables := s.sstables

	// Publish the new table in the active in-memory list.
	s.sstables = []*SSTable{newTable}

	// Only after the new SSTable is published do we remove
	// the old SSTable files.
	for _, table := range oldTables {
		if err := os.Remove(table.path); err != nil {
			return fmt.Errorf(
				"compaction completed, but could not remove old SSTable %s: %w",
				table.path,
				err,
			)
		}
	}

	// Sync the directory after deleting old files.
	dirFile, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open SSTable directory after compaction: %w", err)
	}

	if err := dirFile.Sync(); err != nil {
		_ = dirFile.Close()
		return fmt.Errorf("sync SSTable directory after compaction: %w", err)
	}

	if err := dirFile.Close(); err != nil {
		return fmt.Errorf("close SSTable directory after compaction: %w", err)
	}

	return nil
}

// Scan returns the latest live entries in the range [startKey, endKey).
// An empty startKey means no lower bound.
// An empty endKey means no upper bound.
func (s *PersistentStore) Scan(
	startKey string,
	endKey string,
) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if startKey != "" && endKey != "" && startKey >= endKey {
		return nil, nil
	}

	// Store the newest version of every key.
	// Priority: MemTable, then SSTables newest first.
	latest := make(map[string]Entry)

	// MemTable always contains the newest in-memory version.
	for _, entry := range s.memory.Entries() {
		if startKey != "" && entry.Key < startKey {
			continue
		}

		if endKey != "" && entry.Key >= endKey {
			continue
		}

		latest[entry.Key] = entry
	}

	// Search SSTables newest first.
	// Never overwrite an entry already found in a newer source.
	for _, table := range s.sstables {
		entries, err := table.ReadAll()
		if err != nil {
			return nil, fmt.Errorf("read SSTable during scan: %w", err)
		}

		for _, entry := range entries {
			if startKey != "" && entry.Key < startKey {
				continue
			}

			if endKey != "" && entry.Key >= endKey {
				continue
			}

			if _, exists := latest[entry.Key]; !exists {
				latest[entry.Key] = entry
			}
		}
	}

	// Return only live entries in sorted order.
	keys := make([]string, 0, len(latest))

	for key, entry := range latest {
		if !entry.Deleted {
			keys = append(keys, key)
		}
	}

	sort.Strings(keys)

	result := make([]Entry, 0, len(keys))

	for _, key := range keys {
		result = append(result, latest[key])
	}

	return result, nil
}

func (s *PersistentStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.log.Close()
}

var _ Store = (*PersistentStore)(nil)
