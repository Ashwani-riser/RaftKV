package storage

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestMemTablePutAndGet(t *testing.T) {
	m := NewMemTable()

	if err := m.Put("name", "Ashwani"); err != nil {
		t.Fatal(err)
	}

	got, err := m.Get("name")
	if err != nil {
		t.Fatal(err)
	}

	if got != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", got)
	}
}

func TestMemTableSortedOrder(t *testing.T) {
	m := NewMemTable()

	keys := []string{"mango", "apple", "banana"}

	for _, key := range keys {
		if err := m.Put(key, "value"); err != nil {
			t.Fatal(err)
		}
	}

	var got []string
	current := m.head.forward[0]

	for current != nil {
		got = append(got, current.key)
		current = current.forward[0]
	}

	expected := []string{"apple", "banana", "mango"}

	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected %v, got %v", expected, got)
	}
}

func TestMemTableUpdate(t *testing.T) {
	m := NewMemTable()

	m.Put("language", "C++")
	m.Put("language", "Go")

	got, err := m.Get("language")
	if err != nil {
		t.Fatal(err)
	}

	if got != "Go" {
		t.Fatalf("expected Go, got %s", got)
	}

	if m.Len() != 1 {
		t.Fatalf("expected length 1, got %d", m.Len())
	}
}

func TestMemTableDelete(t *testing.T) {
	m := NewMemTable()

	m.Put("name", "Ashwani")

	if err := m.Delete("name"); err != nil {
		t.Fatal(err)
	}

	if _, err := m.Get("name"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	if m.Len() != 1 {
		t.Fatalf("expected length 1 after deletion, got %d", m.Len())
	}

	entries := m.Entries()

	expected := []Entry{
		{Key: "name", Value: "", Deleted: true},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableDeleteMissingKey(t *testing.T) {
	m := NewMemTable()

	if err := m.Delete("missing"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestMemTablePutAfterDelete(t *testing.T) {
	m := NewMemTable()

	m.Put("language", "C++")

	if err := m.Delete("language"); err != nil {
		t.Fatal(err)
	}

	if err := m.Put("language", "Go"); err != nil {
		t.Fatal(err)
	}

	got, err := m.Get("language")
	if err != nil {
		t.Fatal(err)
	}

	if got != "Go" {
		t.Fatalf("expected Go, got %s", got)
	}

	if m.Len() != 1 {
		t.Fatalf("expected length 1, got %d", m.Len())
	}

	entries := m.Entries()

	if len(entries) != 1 || entries[0].Deleted {
		t.Fatalf("expected one active entry, got %v", entries)
	}
}

func TestMemTableApplyEntry(t *testing.T) {
	m := NewMemTable()

	err := m.ApplyEntry(Entry{
		Key:     "apple",
		Value:   "",
		Deleted: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := m.Get("apple"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	if m.Len() != 1 {
		t.Fatalf("expected length 1, got %d", m.Len())
	}

	entries := m.Entries()

	if len(entries) != 1 || !entries[0].Deleted {
		t.Fatalf("expected tombstone entry, got %v", entries)
	}
}

func TestMemTableMissingKey(t *testing.T) {
	m := NewMemTable()

	if _, err := m.Get("missing"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestMemTableConcurrentAccess(t *testing.T) {
	m := NewMemTable()

	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			key := fmt.Sprintf("key-%d", id)

			if err := m.Put(key, "value"); err != nil {
				t.Error(err)
				return
			}

			if _, err := m.Get(key); err != nil {
				t.Error(err)
			}
		}(i)
	}

	wg.Wait()

	if m.Len() != 10 {
		t.Fatalf("expected 10 keys, got %d", m.Len())
	}
}

func TestMemTableEntries(t *testing.T) {
	m := NewMemTable()

	m.Put("mango", "30")
	m.Put("apple", "10")
	m.Put("banana", "20")

	entries := m.Entries()

	expected := []Entry{
		{Key: "apple", Value: "10"},
		{Key: "banana", Value: "20"},
		{Key: "mango", Value: "30"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}

	if m.Len() != 3 {
		t.Fatalf("expected length 3, got %d", m.Len())
	}
}

// SCAN TESTS

func TestMemTableScanRange(t *testing.T) {
	m := NewMemTable()

	m.Put("apple", "1")
	m.Put("banana", "2")
	m.Put("cherry", "3")
	m.Put("date", "4")

	entries, err := m.Scan("banana", "date")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableScanSortedOrder(t *testing.T) {
	m := NewMemTable()

	m.Put("cherry", "3")
	m.Put("apple", "1")
	m.Put("banana", "2")

	entries, err := m.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "1"},
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableScanExcludesTombstones(t *testing.T) {
	m := NewMemTable()

	m.Put("apple", "1")
	m.Put("banana", "2")
	m.Put("cherry", "3")

	if err := m.Delete("banana"); err != nil {
		t.Fatal(err)
	}

	entries, err := m.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "1"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableScanInvalidRange(t *testing.T) {
	m := NewMemTable()

	m.Put("apple", "1")
	m.Put("banana", "2")

	entries, err := m.Scan("banana", "apple")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("expected empty result, got %v", entries)
	}
}

func TestMemTableScanOnlyStartKey(t *testing.T) {
	m := NewMemTable()

	m.Put("apple", "1")
	m.Put("banana", "2")
	m.Put("cherry", "3")

	entries, err := m.Scan("banana", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableScanOnlyEndKey(t *testing.T) {
	m := NewMemTable()

	m.Put("apple", "1")
	m.Put("banana", "2")
	m.Put("cherry", "3")

	entries, err := m.Scan("", "cherry")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "1"},
		{Key: "banana", Value: "2"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("expected %v, got %v", expected, entries)
	}
}

func TestMemTableScanEmpty(t *testing.T) {
	m := NewMemTable()

	entries, err := m.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("expected empty result, got %v", entries)
	}
}
