package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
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
