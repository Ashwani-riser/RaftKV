package storage

import "testing"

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
