package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestAppendAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	log, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	records := []Record{
		{
			Operation: OpPut,
			Key:       "name",
			Value:     "Ashwani",
		},
		{
			Operation: OpPut,
			Key:       "language",
			Value:     "Go",
		},
		{
			Operation: OpDelete,
			Key:       "language",
		},
	}

	for _, record := range records {
		if err := log.Append(record); err != nil {
			t.Fatal(err)
		}
	}

	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != len(records) {
		t.Fatalf("expected %d records, got %d", len(records), len(got))
	}

	for i := range records {
		if got[i] != records[i] {
			t.Errorf("record %d: expected %+v, got %+v", i, records[i], got[i])
		}
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplayAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	log, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	record := Record{
		Operation: OpPut,
		Key:       "name",
		Value:     "Ashwani",
	}

	if err := log.Append(record); err != nil {
		t.Fatal(err)
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	log, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 1 {
		t.Fatalf("expected 1 record, got %d", len(got))
	}

	if got[0] != record {
		t.Fatalf("expected %+v, got %+v", record, got[0])
	}
}

func TestRejectInvalidOperation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	log, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	record := Record{
		Operation: "INVALID",
		Key:       "name",
		Value:     "Ashwani",
	}

	if err := log.Append(record); err == nil {
		t.Fatal("expected error for invalid operation")
	}
}

func TestReplayIgnoresIncompleteFinalRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	log, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	record := Record{
		Operation: OpPut,
		Key:       "name",
		Value:     "Ashwani",
	}

	if err := log.Append(record); err != nil {
		t.Fatal(err)
	}

	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a crash during the final record write.
	if _, err := file.WriteString(`{"operation":"PUT","key":"broken"`); err != nil {
		file.Close()
		t.Fatal(err)
	}

	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	log, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 1 {
		t.Fatalf("expected 1 valid record, got %d", len(got))
	}

	if got[0] != record {
		t.Fatalf("expected %+v, got %+v", record, got[0])
	}
}

func TestConcurrentAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	log, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	const goroutines = 10
	const recordsPerGoroutine = 100

	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			for j := 0; j < recordsPerGoroutine; j++ {
				record := Record{
					Operation: OpPut,
					Key:       fmt.Sprintf("key-%d-%d", id, j),
					Value:     fmt.Sprintf("value-%d-%d", id, j),
				}

				if err := log.Append(record); err != nil {
					t.Errorf("append failed: %v", err)
					return
				}
			}
		}(i)
	}

	wg.Wait()

	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}

	expected := goroutines * recordsPerGoroutine

	if len(got) != expected {
		t.Fatalf("expected %d records, got %d", expected, len(got))
	}
}
