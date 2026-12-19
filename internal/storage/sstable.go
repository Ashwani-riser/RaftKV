package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	sstableIndexInterval   = 16
	bloomFalsePositiveRate = 0.01
)

type sparseIndexEntry struct {
	key    string
	offset int64
}

type BloomFilter struct {
	bits      []uint64
	numBits   uint64
	numHashes uint64
}

type SSTable struct {
	path string

	indexMu    sync.RWMutex
	index      []sparseIndexEntry
	indexBuilt bool
	bloom      *BloomFilter
}

// SSTableReader reads entries sequentially from an SSTable.
type SSTableReader struct {
	file        *os.File
	reader      *bufio.Reader
	previousKey string
	hasPrevious bool
	closed      bool
}

func newBloomFilter(expectedItems uint64) *BloomFilter {
	if expectedItems == 0 {
		expectedItems = 1
	}

	n := float64(expectedItems)
	p := bloomFalsePositiveRate

	m := uint64(math.Ceil(-(n * math.Log(p)) / (math.Ln2 * math.Ln2)))

	if m < 64 {
		m = 64
	}

	k := uint64(math.Round((float64(m) / n) * math.Ln2))

	if k < 1 {
		k = 1
	}

	return &BloomFilter{
		bits:      make([]uint64, (m+63)/64),
		numBits:   m,
		numHashes: k,
	}
}

// getHashes generates two independent hash values.
func getHashes(key string) (uint64, uint64) {
	first := fnv.New64a()
	_, _ = first.Write([]byte(key))
	hash1 := first.Sum64()

	second := fnv.New64()
	_, _ = second.Write([]byte(key))
	hash2 := second.Sum64()

	if hash2 == 0 {
		hash2 = 1
	}

	return hash1, hash2
}

func (b *BloomFilter) Add(key string) {
	if b == nil || b.numBits == 0 {
		return
	}

	hash1, hash2 := getHashes(key)

	for i := uint64(0); i < b.numHashes; i++ {
		position := (hash1 + i*hash2) % b.numBits

		word := position / 64
		bit := position % 64

		b.bits[word] |= uint64(1) << bit
	}
}

// MightContain returns false only when the key is definitely absent.
func (b *BloomFilter) MightContain(key string) bool {
	if b == nil || b.numBits == 0 {
		return true
	}

	hash1, hash2 := getHashes(key)

	for i := uint64(0); i < b.numHashes; i++ {
		position := (hash1 + i*hash2) % b.numBits

		word := position / 64
		bit := position % 64

		if b.bits[word]&(uint64(1)<<bit) == 0 {
			return false
		}
	}

	return true
}

func WriteSSTable(dir string, id uint64, entries []Entry) (*SSTable, error) {
	if dir == "" {
		return nil, errors.New("SSTable directory cannot be empty")
	}

	if len(entries) == 0 {
		return nil, errors.New("cannot write empty SSTable")
	}

	// Ensure entries are sorted and keys are unique.
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			return nil, errors.New("SSTable entries must have unique sorted keys")
		}
	}

	for _, entry := range entries {
		if entry.Key == "" {
			return nil, errors.New("SSTable contains empty key")
		}
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create SSTable directory: %w", err)
	}

	finalPath := filepath.Join(dir, fmt.Sprintf("%06d.sst", id))

	// Never overwrite an existing SSTable.
	if _, err := os.Stat(finalPath); err == nil {
		return nil, fmt.Errorf("SSTable already exists: %s", finalPath)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("check SSTable path: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, "*.tmp")
	if err != nil {
		return nil, fmt.Errorf("create temporary SSTable: %w", err)
	}

	tempPath := tempFile.Name()
	published := false

	defer func() {
		if !published {
			_ = os.Remove(tempPath)
		}
	}()

	writer := bufio.NewWriter(tempFile)
	encoder := json.NewEncoder(writer)

	for _, entry := range entries {
		// Encode the complete Entry, including its Deleted field.
		if err := encoder.Encode(entry); err != nil {
			_ = tempFile.Close()
			return nil, fmt.Errorf("encode SSTable entry: %w", err)
		}
	}

	if err := writer.Flush(); err != nil {
		_ = tempFile.Close()
		return nil, fmt.Errorf("flush SSTable buffer: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		_ = tempFile.Close()
		return nil, fmt.Errorf("sync SSTable: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return nil, fmt.Errorf("close SSTable: %w", err)
	}

	// Publish the complete file atomically.
	if err := os.Link(tempPath, finalPath); err != nil {
		return nil, fmt.Errorf("publish SSTable: %w", err)
	}

	if err := os.Remove(tempPath); err != nil {
		_ = os.Remove(finalPath)
		return nil, fmt.Errorf("remove temporary SSTable: %w", err)
	}

	published = true

	// Sync the directory so the published filename is durable.
	dirFile, err := os.Open(dir)
	if err != nil {
		_ = os.Remove(finalPath)
		return nil, fmt.Errorf("open SSTable directory: %w", err)
	}

	if err := dirFile.Sync(); err != nil {
		_ = dirFile.Close()
		_ = os.Remove(finalPath)
		return nil, fmt.Errorf("sync SSTable directory: %w", err)
	}

	if err := dirFile.Close(); err != nil {
		_ = os.Remove(finalPath)
		return nil, fmt.Errorf("close SSTable directory: %w", err)
	}

	return &SSTable{path: finalPath}, nil
}

// ensureIndex builds both the sparse index and Bloom Filter.
func (s *SSTable) ensureIndex() error {
	s.indexMu.RLock()
	built := s.indexBuilt
	s.indexMu.RUnlock()

	if built {
		return nil
	}

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	if s.indexBuilt {
		return nil
	}

	file, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("open SSTable for indexing: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)

	var index []sparseIndexEntry
	var offset int64
	var previousKey string
	var count uint64

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) > 0 {
				return errors.New("incomplete SSTable record")
			}
			break
		}

		if err != nil {
			return fmt.Errorf("read SSTable for indexing: %w", err)
		}

		var entry Entry

		if err := json.Unmarshal(line, &entry); err != nil {
			return fmt.Errorf("decode SSTable entry: %w", err)
		}

		if entry.Key == "" {
			return errors.New("SSTable contains empty key")
		}

		if count > 0 && previousKey >= entry.Key {
			return errors.New("SSTable entries are not sorted")
		}

		if count%sstableIndexInterval == 0 {
			index = append(index, sparseIndexEntry{
				key:    entry.Key,
				offset: offset,
			})
		}

		previousKey = entry.Key
		offset += int64(len(line))
		count++
	}

	// Build Bloom Filter using the actual number of entries.
	bloom := newBloomFilter(count)

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind SSTable: %w", err)
	}

	reader = bufio.NewReader(file)

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) > 0 {
				return errors.New("incomplete SSTable record")
			}
			break
		}

		if err != nil {
			return fmt.Errorf("read SSTable for Bloom Filter: %w", err)
		}

		var entry Entry

		if err := json.Unmarshal(line, &entry); err != nil {
			return fmt.Errorf("decode SSTable entry: %w", err)
		}

		bloom.Add(entry.Key)
	}

	s.index = index
	s.bloom = bloom
	s.indexBuilt = true

	return nil
}

// Lookup searches for a key and distinguishes a missing key
// from a tombstone.
func (s *SSTable) Lookup(key string) (Entry, bool, error) {
	if s == nil || s.path == "" {
		return Entry{}, false, errors.New("invalid SSTable")
	}

	if key == "" {
		return Entry{}, false, errors.New("key cannot be empty")
	}

	if err := s.ensureIndex(); err != nil {
		return Entry{}, false, err
	}

	s.indexMu.RLock()

	// Bloom Filter negative: key is definitely absent.
	if !s.bloom.MightContain(key) {
		s.indexMu.RUnlock()
		return Entry{}, false, nil
	}

	// Find the last indexed key that is <= target key.
	position := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].key > key
	})

	var offset int64

	if position > 0 {
		offset = s.index[position-1].offset
	}

	s.indexMu.RUnlock()

	file, err := os.Open(s.path)
	if err != nil {
		return Entry{}, false, fmt.Errorf("open SSTable: %w", err)
	}
	defer file.Close()

	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return Entry{}, false, fmt.Errorf("seek SSTable: %w", err)
	}

	reader := bufio.NewReader(file)

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) > 0 {
				return Entry{}, false, errors.New("incomplete SSTable record")
			}

			return Entry{}, false, nil
		}

		if err != nil {
			return Entry{}, false, fmt.Errorf("read SSTable: %w", err)
		}

		var entry Entry

		if err := json.Unmarshal(line, &entry); err != nil {
			return Entry{}, false, fmt.Errorf("decode SSTable entry: %w", err)
		}

		if entry.Key == key {
			return entry, true, nil
		}

		if entry.Key > key {
			return Entry{}, false, nil
		}
	}
}

// Get searches for a live value using Lookup.
func (s *SSTable) Get(key string) (string, error) {
	entry, found, err := s.Lookup(key)

	if err != nil {
		return "", err
	}

	if !found || entry.Deleted {
		return "", ErrKeyNotFound
	}

	return entry.Value, nil
}

// ReadAll reads all entries, including tombstones, from an SSTable.
func (s *SSTable) ReadAll() ([]Entry, error) {
	if s == nil || s.path == "" {
		return nil, errors.New("invalid SSTable")
	}

	file, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("open SSTable: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var entries []Entry

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) > 0 {
				return nil, errors.New("incomplete SSTable record")
			}
			break
		}

		if err != nil {
			return nil, fmt.Errorf("read SSTable: %w", err)
		}

		var entry Entry

		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("decode SSTable entry: %w", err)
		}

		if entry.Key == "" {
			return nil, errors.New("SSTable contains empty key")
		}

		if len(entries) > 0 && entries[len(entries)-1].Key >= entry.Key {
			return nil, errors.New("SSTable entries are not sorted")
		}

		entries = append(entries, entry)
	}

	return entries, nil
}

// OpenReader opens an SSTable for sequential reading.
func (s *SSTable) OpenReader() (*SSTableReader, error) {
	if s == nil || s.path == "" {
		return nil, errors.New("invalid SSTable")
	}

	file, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("open SSTable reader: %w", err)
	}

	return &SSTableReader{
		file:   file,
		reader: bufio.NewReader(file),
	}, nil
}

// Next returns the next entry.
// The second return value is false when the SSTable reaches EOF.
func (r *SSTableReader) Next() (Entry, bool, error) {
	if r == nil || r.closed {
		return Entry{}, false, errors.New("SSTable reader is closed")
	}

	line, err := r.reader.ReadBytes('\n')

	if err == io.EOF {
		if len(line) > 0 {
			return Entry{}, false, errors.New("incomplete SSTable record")
		}

		return Entry{}, false, nil
	}

	if err != nil {
		return Entry{}, false, fmt.Errorf("read SSTable entry: %w", err)
	}

	var entry Entry

	if err := json.Unmarshal(line, &entry); err != nil {
		return Entry{}, false, fmt.Errorf("decode SSTable entry: %w", err)
	}

	if entry.Key == "" {
		return Entry{}, false, errors.New("SSTable contains empty key")
	}

	if r.hasPrevious && r.previousKey >= entry.Key {
		return Entry{}, false, errors.New("SSTable entries are not sorted")
	}

	r.previousKey = entry.Key
	r.hasPrevious = true

	return entry, true, nil
}

// Close closes the underlying SSTable file.
func (r *SSTableReader) Close() error {
	if r == nil || r.closed {
		return nil
	}

	r.closed = true

	if err := r.file.Close(); err != nil {
		return fmt.Errorf("close SSTable reader: %w", err)
	}

	return nil
}
