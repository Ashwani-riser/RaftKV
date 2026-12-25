package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"
)

func TestPersistentStoreRecoversAfterReopen(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("name", "Ashwani"); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("language", "Go"); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	tests := []struct {
		key      string
		expected string
	}{
		{"name", "Ashwani"},
		{"language", "Go"},
	}

	for _, tc := range tests {
		got, err := recovered.Get(tc.key)
		if err != nil {
			t.Fatalf("Get(%s): %v", tc.key, err)
		}

		if got != tc.expected {
			t.Errorf("expected %s, got %s", tc.expected, got)
		}
	}
}

func TestPersistentStoreFlushToSSTable(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("banana", "20"); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("mango", "30"); err != nil {
		t.Fatal(err)
	}

	table, err := store.FlushToSSTable(sstableDir, 1)
	if err != nil {
		t.Fatal(err)
	}

	got, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
		{Key: "mango", Value: "30"},
	}

	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected %+v, got %+v", expected, got)
	}
}

func TestPersistentStoreRecoversFromSSTable(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Clear WAL to verify recovery from SSTable alone.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	got, err := recovered.Get("apple")
	if err != nil {
		t.Fatal(err)
	}

	if got != "10" {
		t.Fatalf("expected apple=10, got %s", got)
	}
}

// TestPersistentStoreDeleteSurvivesRestart verifies that a DELETE
// in the WAL prevents an old SSTable value from reappearing.
func TestPersistentStoreDeleteSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Delete("apple"); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	if _, err := recovered.Get("apple"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound after restart, got %v", err)
	}

	if err := recovered.Put("banana", "20"); err != nil {
		t.Fatal(err)
	}

	got, err := recovered.Get("banana")
	if err != nil {
		t.Fatal(err)
	}

	if got != "20" {
		t.Fatalf("expected banana=20, got %s", got)
	}
}

// TestPersistentStoreRecoversTombstoneFromSSTable verifies that
// a flushed tombstone survives even when the WAL is cleared.
func TestPersistentStoreRecoversTombstoneFromSSTable(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if err := store.Delete("apple"); err != nil {
		t.Fatal(err)
	}

	table, err := store.FlushToSSTable(sstableDir, 1)
	if err != nil {
		t.Fatal(err)
	}

	entries, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 1 || !entries[0].Deleted {
		t.Fatalf("expected apple tombstone in SSTable, got %+v", entries)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	if _, err := recovered.Get("apple"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound after SSTable recovery, got %v", err)
	}
}

// TestPersistentStoreNewestSSTableWins verifies that the newest
// SSTable's value takes precedence over an older SSTable's value.
func TestPersistentStoreNewestSSTableWins(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "50"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Remove WAL so the read must come from SSTables.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	got, err := recovered.Get("apple")
	if err != nil {
		t.Fatal(err)
	}

	if got != "50" {
		t.Fatalf("expected newest value 50, got %s", got)
	}
}

// TestPersistentStoreNewestTombstoneWins verifies that a tombstone
// in a newer SSTable prevents an older value from reappearing.
func TestPersistentStoreNewestTombstoneWins(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Delete("apple"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Remove WAL so the tombstone must be read from the newer SSTable.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	if _, err := recovered.Get("apple"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

// TestPersistentStoreFallsBackToOlderSSTable verifies that when
// a key is absent from the newest SSTable, older SSTables are searched.
func TestPersistentStoreFallsBackToOlderSSTable(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	// First SSTable contains apple and banana.
	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("banana", "20"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	// Newer SSTable contains mango.
	if err := store.Put("mango", "30"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Remove WAL to force SSTable-only reads.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	tests := []struct {
		key      string
		expected string
	}{
		{"apple", "10"},
		{"banana", "20"},
		{"mango", "30"},
	}

	for _, tc := range tests {
		got, err := recovered.Get(tc.key)
		if err != nil {
			t.Fatalf("Get(%s): %v", tc.key, err)
		}

		if got != tc.expected {
			t.Errorf("Get(%s): expected %s, got %s",
				tc.key, tc.expected, got)
		}
	}
}

// TestCompactSSTablesMergesMultipleTables verifies that multiple
// SSTables are merged into one sorted SSTable.
func TestCompactSSTablesMergesMultipleTables(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("banana", "20"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("mango", "30"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.CompactSSTables(sstableDir, 3); err != nil {
		t.Fatalf("compaction failed: %v", err)
	}

	if len(store.sstables) != 1 {
		t.Fatalf("expected one SSTable after compaction, got %d",
			len(store.sstables))
	}

	got, err := store.sstables[0].ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
		{Key: "mango", Value: "30"},
	}

	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected %+v, got %+v", expected, got)
	}

	// Verify old SSTable files have been removed.
	if _, err := os.Stat(filepath.Join(sstableDir, "000001.sst")); !os.IsNotExist(err) {
		t.Fatalf("expected old SSTable 000001.sst to be removed")
	}

	if _, err := os.Stat(filepath.Join(sstableDir, "000002.sst")); !os.IsNotExist(err) {
		t.Fatalf("expected old SSTable 000002.sst to be removed")
	}

	if _, err := os.Stat(filepath.Join(sstableDir, "000003.sst")); err != nil {
		t.Fatalf("expected compacted SSTable to exist: %v", err)
	}
}

// TestCompactSSTablesNewestVersionWins verifies that the newest
// version of a duplicate key survives compaction.
func TestCompactSSTablesNewestVersionWins(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "50"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.CompactSSTables(sstableDir, 3); err != nil {
		t.Fatal(err)
	}

	entries, err := store.sstables[0].ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected one entry, got %+v", entries)
	}

	if entries[0].Key != "apple" || entries[0].Value != "50" {
		t.Fatalf("expected newest apple=50, got %+v", entries[0])
	}
}

// TestCompactSSTablesPreservesNewestTombstone verifies that a
// newer tombstone wins over an older value and remains in output.
func TestCompactSSTablesPreservesNewestTombstone(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Delete("apple"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.CompactSSTables(sstableDir, 3); err != nil {
		t.Fatal(err)
	}

	entries, err := store.sstables[0].ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected one entry, got %+v", entries)
	}

	if entries[0].Key != "apple" || !entries[0].Deleted {
		t.Fatalf("expected apple tombstone, got %+v", entries[0])
	}

	if _, err := store.Get("apple"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound after compaction, got %v", err)
	}
}

// TestCompactSSTablesRecoversAfterRestart verifies that the compacted
// SSTable is discovered and readable after restarting the store.
func TestCompactSSTablesRecoversAfterRestart(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "50"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("banana", "20"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.CompactSSTables(sstableDir, 3); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Clear WAL so recovery depends entirely on the compacted SSTable.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	tests := []struct {
		key      string
		expected string
	}{
		{"apple", "50"},
		{"banana", "20"},
	}

	for _, tc := range tests {
		got, err := recovered.Get(tc.key)
		if err != nil {
			t.Fatalf("Get(%s): %v", tc.key, err)
		}

		if got != tc.expected {
			t.Errorf("Get(%s): expected %s, got %s",
				tc.key, tc.expected, got)
		}
	}
}

// TestCompactSSTablesRequiresMultipleTables verifies that compaction
// rejects a request when fewer than two SSTables are available.
func TestCompactSSTablesRequiresMultipleTables(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.CompactSSTables(sstableDir, 2); err == nil {
		t.Fatal("expected compaction to fail with only one SSTable")
	}
}

func TestPersistentStoreScanRange(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	store.Put("apple", "10")
	store.Put("banana", "20")
	store.Put("cherry", "30")
	store.Put("date", "40")

	entries, err := store.Scan("banana", "date")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "banana", Value: "20"},
		{Key: "cherry", Value: "30"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %+v, got %+v", expected, entries)
	}
}

func TestPersistentStoreScanMemTableOverridesSSTable(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("apple", "old"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "latest"); err != nil {
		t.Fatal(err)
	}

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "latest"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %+v, got %+v", expected, entries)
	}
}

func TestPersistentStoreScanNewestSSTableWins(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "old"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "new"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Clear WAL to test SSTable precedence only.
	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	entries, err := recovered.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "new"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %+v, got %+v", expected, entries)
	}
}

func TestPersistentStoreScanExcludesTombstones(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	store.Put("apple", "10")
	store.Put("banana", "20")
	store.Put("cherry", "30")

	if err := store.Delete("banana"); err != nil {
		t.Fatal(err)
	}

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "cherry", Value: "30"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %+v, got %+v", expected, entries)
	}
}

func TestPersistentStoreScanNewestTombstoneWins(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Put("apple", "10"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		t.Fatal(err)
	}

	if err := store.Delete("apple"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.FlushToSSTable(sstableDir, 2); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Truncate(walPath, 0); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	entries, err := recovered.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("expected empty result, got %+v", entries)
	}
}

func TestPersistentStoreScanSortedOrder(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	store.Put("mango", "30")
	store.Put("apple", "10")
	store.Put("banana", "20")

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
		{Key: "mango", Value: "30"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %+v, got %+v", expected, entries)
	}
}

func TestPersistentStoreScanInvalidRange(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	store.Put("apple", "10")
	store.Put("banana", "20")

	entries, err := store.Scan("banana", "apple")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("expected empty result, got %+v", entries)
	}
}

func TestPersistentStoreScanEmpty(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("expected empty result, got %+v", entries)
	}
}

func BenchmarkPersistentStoreGetFromSSTable(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}

	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%04d", i)

		if err := store.Put(key, "benchmark-value"); err != nil {
			b.Fatal(err)
		}
	}

	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		b.Fatal(err)
	}

	if err := store.Close(); err != nil {
		b.Fatal(err)
	}

	// Clear WAL so reads come from SSTable after recovery.
	if err := os.Truncate(walPath, 0); err != nil {
		b.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}
	defer recovered.Close()

	// Warm-up: build the SSTable index and Bloom filter.
	if _, err := recovered.Get("key-0500"); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := recovered.Get("key-0500")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func reportLatencyPercentiles(b *testing.B, latencies []int64) {
	b.Helper()

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	percentile := func(p float64) int64 {
		index := int(float64(len(latencies)-1) * p)
		return latencies[index]
	}

	b.ReportMetric(float64(percentile(0.50)), "p50-ns/op")
	b.ReportMetric(float64(percentile(0.95)), "p95-ns/op")
	b.ReportMetric(float64(percentile(0.99)), "p99-ns/op")
}

func BenchmarkPersistentStoreGetLatency(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	if err := store.Put("benchmark-key", "benchmark-value"); err != nil {
		b.Fatal(err)
	}

	latencies := make([]int64, b.N)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		start := time.Now()

		_, err := store.Get("benchmark-key")
		if err != nil {
			b.Fatal(err)
		}

		latencies[i] = time.Since(start).Nanoseconds()
	}

	b.StopTimer()
	reportLatencyPercentiles(b, latencies)
}

func BenchmarkPersistentStoreGetFromSSTableLatency(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")
	sstableDir := filepath.Join(dir, "sstables")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}

	// Create 1000 records.
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%04d", i)
		value := fmt.Sprintf("value-%04d", i)

		if err := store.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}

	// Flush records to SSTable.
	if _, err := store.FlushToSSTable(sstableDir, 1); err != nil {
		b.Fatal(err)
	}

	if err := store.Close(); err != nil {
		b.Fatal(err)
	}

	// Clear WAL so GET is served from SSTable, not MemTable.
	if err := os.Truncate(walPath, 0); err != nil {
		b.Fatal(err)
	}

	recovered, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}
	defer recovered.Close()

	// Warm up: build SSTable index and Bloom filter.
	if _, err := recovered.Get("key-0500"); err != nil {
		b.Fatal(err)
	}

	latencies := make([]int64, b.N)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		start := time.Now()

		if _, err := recovered.Get("key-0500"); err != nil {
			b.Fatal(err)
		}

		latencies[i] = time.Since(start).Nanoseconds()
	}

	b.StopTimer()
	reportLatencyPercentiles(b, latencies)
}

func BenchmarkPersistentStoreScanLatency(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStore(walPath)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	// Create 1000 records.
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%04d", i)
		value := fmt.Sprintf("value-%04d", i)

		if err := store.Put(key, value); err != nil {
			b.Fatal(err)
		}
	}

	latencies := make([]int64, b.N)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		start := time.Now()

		entries, err := store.Scan("key-0100", "key-0900")
		if err != nil {
			b.Fatal(err)
		}
		if len(entries) != 800 {
			b.Fatalf("expected 800 entries, got %d", len(entries))
		}

		latencies[i] = time.Since(start).Nanoseconds()
	}

	b.StopTimer()
	reportLatencyPercentiles(b, latencies)
}

func BenchmarkPersistentStorePutWithSync(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStoreWithSync(walPath, true)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		if err := store.Put(key, "benchmark-value"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPersistentStorePutWithoutSync(b *testing.B) {
	dir := b.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	store, err := OpenPersistentStoreWithSync(walPath, false)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		if err := store.Put(key, "benchmark-value"); err != nil {
			b.Fatal(err)
		}
	}
}
