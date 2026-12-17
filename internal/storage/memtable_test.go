// Is file mein hum test karenge:
// 1. Insert aur Get
// 2. Keys ka sorted order
// 3. Existing key update
// 4. Delete
// 5. Non-existing key
// 6. Concurrent Put/Get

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

	if m.Len() != 0 {
		t.Fatalf("expected length 0, got %d", m.Len())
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
