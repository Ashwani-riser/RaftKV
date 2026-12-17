// Is test mein verify karenge:
// 1. SSTable file create hoti hai.
// 2. Entries correctly write aur read hoti hain.
// 3. Entries sorted order mein rehti hain.
// 4. Existing SSTable overwrite nahi hoti.
// 5. Empty SSTable reject hoti hai.

package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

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
