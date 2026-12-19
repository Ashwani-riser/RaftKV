package storage

import (
	"reflect"
	"testing"
)

func TestPutAndGet(t *testing.T) {
	store := NewInMemoryStore()

	err := store.Put("name", "RaftKV")
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if value != "RaftKV" {
		t.Fatalf("Expected RaftKV, got %s", value)
	}
}

func TestUpdate(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("name", "OldValue")
	store.Put("name", "NewValue")

	value, err := store.Get("name")
	if err != nil {
		t.Fatal(err)
	}

	if value != "NewValue" {
		t.Fatalf("Expected NewValue, got %s", value)
	}
}

func TestDelete(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("name", "RaftKV")

	err := store.Delete("name")
	if err != nil {
		t.Fatal(err)
	}

	_, err = store.Get("name")
	if err == nil {
		t.Fatal("Expected error for deleted key")
	}
}

func TestGetMissingKey(t *testing.T) {
	store := NewInMemoryStore()

	_, err := store.Get("unknown")
	if err == nil {
		t.Fatal("Expected error for missing key")
	}
}

func TestDeleteMissingKey(t *testing.T) {
	store := NewInMemoryStore()

	err := store.Delete("unknown")
	if err == nil {
		t.Fatal("Expected error for missing key")
	}
}

func TestScanRange(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("apple", "1")
	store.Put("banana", "2")
	store.Put("cherry", "3")
	store.Put("date", "4")

	entries, err := store.Scan("banana", "date")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("Expected %v, got %v", expected, entries)
	}
}

func TestScanReturnsSortedEntries(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("cherry", "3")
	store.Put("apple", "1")
	store.Put("banana", "2")

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "1"},
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("Expected %v, got %v", expected, entries)
	}
}

func TestScanWithOnlyStartKey(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("apple", "1")
	store.Put("banana", "2")
	store.Put("cherry", "3")

	entries, err := store.Scan("banana", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "banana", Value: "2"},
		{Key: "cherry", Value: "3"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("Expected %v, got %v", expected, entries)
	}
}

func TestScanWithOnlyEndKey(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("apple", "1")
	store.Put("banana", "2")
	store.Put("cherry", "3")

	entries, err := store.Scan("", "cherry")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	expected := []Entry{
		{Key: "apple", Value: "1"},
		{Key: "banana", Value: "2"},
	}

	if !reflect.DeepEqual(entries, expected) {
		t.Fatalf("Expected %v, got %v", expected, entries)
	}
}

func TestScanInvalidRange(t *testing.T) {
	store := NewInMemoryStore()

	store.Put("apple", "1")
	store.Put("banana", "2")

	entries, err := store.Scan("banana", "apple")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("Expected empty result, got %v", entries)
	}
}

func TestScanEmptyStore(t *testing.T) {
	store := NewInMemoryStore()

	entries, err := store.Scan("", "")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if len(entries) != 0 {
		t.Fatalf("Expected empty result, got %v", entries)
	}
}
