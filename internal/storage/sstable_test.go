package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestWriteAndReadSSTable verifies SSTable creation and reading.
func TestWriteAndReadSSTable(t *testing.T) {
	dir := t.TempDir()

	entries := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
		{Key: "mango", Value: "30"},
	}

	table, err := WriteSSTable(dir, 1, entries)
	if err != nil {
		t.Fatal(err)
	}

	got, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, entries) {
		t.Fatalf("expected %v, got %v", entries, got)
	}

	expectedPath := filepath.Join(dir, "000001.sst")

	if table.path != expectedPath {
		t.Fatalf("expected path %s, got %s", expectedPath, table.path)
	}

	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("SSTable file was not created: %v", err)
	}
}

func TestSSTableRejectsUnsortedEntries(t *testing.T) {
	dir := t.TempDir()

	entries := []Entry{
		{Key: "mango", Value: "30"},
		{Key: "apple", Value: "10"},
	}

	_, err := WriteSSTable(dir, 1, entries)

	if err == nil {
		t.Fatal("expected error for unsorted entries")
	}
}

func TestSSTableRejectsDuplicateKeys(t *testing.T) {
	dir := t.TempDir()

	entries := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "apple", Value: "20"},
	}

	_, err := WriteSSTable(dir, 1, entries)

	if err == nil {
		t.Fatal("expected error for duplicate keys")
	}
}

func TestSSTableRejectsEmptyEntries(t *testing.T) {
	dir := t.TempDir()

	_, err := WriteSSTable(dir, 1, []Entry{})

	if err == nil {
		t.Fatal("expected error for empty SSTable")
	}
}

func TestSSTableDoesNotOverwriteExistingFile(t *testing.T) {
	dir := t.TempDir()

	first := []Entry{
		{Key: "apple", Value: "10"},
	}

	_, err := WriteSSTable(dir, 1, first)
	if err != nil {
		t.Fatal(err)
	}

	second := []Entry{
		{Key: "banana", Value: "20"},
	}

	_, err = WriteSSTable(dir, 1, second)

	if err == nil {
		t.Fatal("expected error when overwriting existing SSTable")
	}

	table := &SSTable{
		path: filepath.Join(dir, "000001.sst"),
	}

	got, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, first) {
		t.Fatalf("existing SSTable was modified: got %v", got)
	}
}

// createTestSSTable creates 40 sorted entries for index testing.
func createTestSSTable(t *testing.T) *SSTable {
	t.Helper()

	dir := t.TempDir()
	entries := make([]Entry, 40)

	for i := 0; i < 40; i++ {
		entries[i] = Entry{
			Key:   fmt.Sprintf("key-%03d", i),
			Value: fmt.Sprintf("value-%03d", i),
		}
	}

	table, err := WriteSSTable(dir, 1, entries)
	if err != nil {
		t.Fatal(err)
	}

	return table
}

func TestSSTableGetFirstKey(t *testing.T) {
	table := createTestSSTable(t)

	got, err := table.Get("key-000")
	if err != nil {
		t.Fatal(err)
	}

	if got != "value-000" {
		t.Fatalf("expected value-000, got %s", got)
	}
}

func TestSSTableGetMiddleKey(t *testing.T) {
	table := createTestSSTable(t)

	got, err := table.Get("key-020")
	if err != nil {
		t.Fatal(err)
	}

	if got != "value-020" {
		t.Fatalf("expected value-020, got %s", got)
	}
}

func TestSSTableGetLastKey(t *testing.T) {
	table := createTestSSTable(t)

	got, err := table.Get("key-039")
	if err != nil {
		t.Fatal(err)
	}

	if got != "value-039" {
		t.Fatalf("expected value-039, got %s", got)
	}
}

func TestSSTableGetMissingKey(t *testing.T) {
	table := createTestSSTable(t)

	_, err := table.Get("key-050")

	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestSSTableGetIndexBoundary(t *testing.T) {
	table := createTestSSTable(t)

	tests := []struct {
		key      string
		expected string
	}{
		{"key-014", "value-014"},
		{"key-015", "value-015"},
		{"key-016", "value-016"},
		{"key-017", "value-017"},
		{"key-031", "value-031"},
		{"key-032", "value-032"},
	}

	for _, tc := range tests {
		t.Run(tc.key, func(t *testing.T) {
			got, err := table.Get(tc.key)
			if err != nil {
				t.Fatal(err)
			}

			if got != tc.expected {
				t.Fatalf("expected %s, got %s", tc.expected, got)
			}
		})
	}
}

// TestBloomFilterContainsInsertedKeys verifies that inserted keys
// are never reported as absent.
func TestBloomFilterContainsInsertedKeys(t *testing.T) {
	filter := newBloomFilter(100)

	keys := []string{
		"apple",
		"banana",
		"mango",
		"orange",
		"grapes",
	}

	for _, key := range keys {
		filter.Add(key)
	}

	for _, key := range keys {
		if !filter.MightContain(key) {
			t.Fatalf("false negative for inserted key: %s", key)
		}
	}
}

// TestBloomFilterRejectsDefinitelyAbsentKey finds a key
// that the filter definitely reports as absent.
func TestBloomFilterRejectsDefinitelyAbsentKey(t *testing.T) {
	filter := newBloomFilter(100)

	filter.Add("apple")
	filter.Add("banana")
	filter.Add("mango")

	foundAbsent := false

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("missing-key-%d", i)

		if !filter.MightContain(key) {
			foundAbsent = true
			break
		}
	}

	if !foundAbsent {
		t.Fatal("Bloom Filter did not reject any definitely absent key")
	}
}

// TestSSTableBuildsBloomFilter verifies that SSTable.Get
// automatically builds its Bloom Filter.
func TestSSTableBuildsBloomFilter(t *testing.T) {
	table := createTestSSTable(t)

	if err := table.ensureIndex(); err != nil {
		t.Fatal(err)
	}

	if table.bloom == nil {
		t.Fatal("expected Bloom Filter to be initialized")
	}

	for i := 0; i < 40; i++ {
		key := fmt.Sprintf("key-%03d", i)

		if !table.bloom.MightContain(key) {
			t.Fatalf("Bloom Filter reported inserted key as absent: %s", key)
		}
	}

	if !table.indexBuilt {
		t.Fatal("expected sparse index to be built")
	}
}

// TestSSTablePersistsTombstone verifies that tombstones survive
// writing to disk and reading the SSTable again.
func TestSSTablePersistsTombstone(t *testing.T) {
	dir := t.TempDir()

	entries := []Entry{
		{Key: "apple", Value: "", Deleted: true},
		{Key: "banana", Value: "20"},
	}

	table, err := WriteSSTable(dir, 1, entries)
	if err != nil {
		t.Fatal(err)
	}

	// Create a fresh SSTable object to read from disk.
	reopened := &SSTable{
		path: table.path,
	}

	got, err := reopened.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, entries) {
		t.Fatalf("expected %v, got %v", entries, got)
	}

	if !got[0].Deleted {
		t.Fatal("expected apple to retain its tombstone")
	}
}

// TestSSTableGetDeletedKey verifies that Get returns
// ErrKeyNotFound for a tombstoned key.
func TestSSTableGetDeletedKey(t *testing.T) {
	dir := t.TempDir()

	entries := []Entry{
		{Key: "apple", Value: "", Deleted: true},
		{Key: "banana", Value: "20"},
	}

	table, err := WriteSSTable(dir, 1, entries)
	if err != nil {
		t.Fatal(err)
	}

	_, err = table.Get("apple")

	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound for deleted key, got %v", err)
	}

	got, err := table.Get("banana")
	if err != nil {
		t.Fatal(err)
	}

	if got != "20" {
		t.Fatalf("expected banana value 20, got %s", got)
	}
}

// TestSSTableReadsOldFormatWithoutDeletedField verifies
// backward compatibility with SSTables created before tombstones.
func TestSSTableReadsOldFormatWithoutDeletedField(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.sst")

	oldData := "{\"Key\":\"apple\",\"Value\":\"10\"}\n" +
		"{\"Key\":\"banana\",\"Value\":\"20\"}\n"

	if err := os.WriteFile(path, []byte(oldData), 0644); err != nil {
		t.Fatal(err)
	}

	table := &SSTable{
		path: path,
	}

	entries, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}

	if entries[0].Deleted || entries[1].Deleted {
		t.Fatal("old SSTable entries should not be marked deleted")
	}
}
